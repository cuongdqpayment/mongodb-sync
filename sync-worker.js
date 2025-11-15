// -- sync-worker.js
const { MongoClient } = require("mongodb");
const config = require("./config");
const fs = require("fs");
const path = require("path");

// Logging utility - Đã sửa để in chi tiết lỗi Error Object
function log(level, message, data = null) {
  const timestamp = new Date().toISOString();
  const logMessage = `[${timestamp}] [${level.toUpperCase()}] ${message}`;
  
  console.log(logMessage);

  // --- PHẦN SỬA ĐỔI ĐỂ DEBUG TỐT HƠN ---
  let outputData = data;
  if (data instanceof Error) {
    // Nếu là đối tượng Error, in message và stack
    outputData = {
      name: data.name,
      message: data.message,
      stack: data.stack,
      // Thêm các thuộc tính khác của lỗi MongoDB nếu có
      code: data.code,
      labels: data.errorLabelSet || data.labels || {}
    };
  }
  
  if (outputData) console.log(JSON.stringify(outputData, null, 2));
  // --- KẾT THÚC PHẦN SỬA ĐỔI ---

  // Write to file if configured (Không đổi)
  if (config.logging.file) {
    const logDir = path.dirname(config.logging.file);
    if (!fs.existsSync(logDir)) {
      fs.mkdirSync(logDir, { recursive: true });
    }
    fs.appendFileSync(
      config.logging.file,
      logMessage + (outputData ? "\n" + JSON.stringify(outputData) : "") + "\n"
    );
  }
}



// (Các hàm getResumeToken, saveResumeToken, getDatabases, getCollections, syncIndexes, initialSync, handleChange, startChangeStream


// Get resume token from destination
async function getResumeToken(destClient) {
  try {
    const tokenDoc = await destClient
      .db(config.sync.tokenDatabase)
      .collection(config.sync.tokenCollection)
      .findOne({ _id: "globalResumeToken" });
    
    return tokenDoc?.token || null;
  } catch (error) {
    log("error", "Failed to get resume token", error);
    return null;
  }
}

// Save resume token to destination
async function saveResumeToken(destClient, token) {
  try {
    await destClient
      .db(config.sync.tokenDatabase)
      .collection(config.sync.tokenCollection)
      .updateOne(
        { _id: "globalResumeToken" },
        { 
          $set: { 
            token, 
            lastUpdate: new Date() 
          } 
        },
        { upsert: true }
      );
  } catch (error) {
    log("error", "Failed to save resume token", error);
  }
}

// Get list of databases to sync
async function getDatabases(srcClient) {
  const adminDb = srcClient.db("admin");
  const { databases } = await adminDb.admin().listDatabases();
  
  return databases
    .map(db => db.name)
    .filter(name => !config.sync.excludeDatabases.includes(name));
}

// Get list of collections in a database
async function getCollections(srcClient, dbName) {
  const db = srcClient.db(dbName);
  const collections = await db.listCollections().toArray();
  
  return collections
    .map(col => col.name)
    .filter(name => !config.sync.excludeCollections.some(pattern => 
      name.includes(pattern)
    ));
}

// Sync indexes for a collection
async function syncIndexes(srcClient, destClient, dbName, collectionName) {
  try {
    const srcCol = srcClient.db(dbName).collection(collectionName);
    const destCol = destClient.db(dbName).collection(collectionName);
    
    const indexes = await srcCol.indexes();
    
    for (const index of indexes) {
      if (index.name === "_id_") continue; // Skip default index
      
      const keys = index.key;
      const options = { name: index.name };
      
      if (index.unique) options.unique = true;
      if (index.sparse) options.sparse = true;
      if (index.expireAfterSeconds) options.expireAfterSeconds = index.expireAfterSeconds;
      
      try {
        await destCol.createIndex(keys, options);
        log("info", `Created index ${index.name} on ${dbName}.${collectionName}`);
      } catch (error) {
        if (error.code !== 85 && error.code !== 86) { // Index already exists
          log("warn", `Failed to create index ${index.name}`, error.message);
        }
      }
    }
  } catch (error) {
    log("error", `Failed to sync indexes for ${dbName}.${collectionName}`, error);
  }
}

// Initial full sync
async function initialSync(srcClient, destClient) {
  log("info", "Starting initial full sync...");
  
  const databases = await getDatabases(srcClient);
  log("info", `Found ${databases.length} databases to sync`, databases);
  
  for (const dbName of databases) {
    log("info", `Syncing database: ${dbName}`);
    
    const collections = await getCollections(srcClient, dbName);
    log("info", `Found ${collections.length} collections in ${dbName}`, collections);
    
    for (const collectionName of collections) {
      try {
        log("info", `Syncing collection: ${dbName}.${collectionName}`);
        
        const srcCol = srcClient.db(dbName).collection(collectionName);
        const destCol = destClient.db(dbName).collection(collectionName);
        
        // Drop destination collection if exists
        try {
          await destCol.drop();
        } catch (error) {
          // Collection doesn't exist, continue
        }
        
        // Copy documents in batches
        const cursor = srcCol.find({});
        let batch = [];
        let count = 0;
        
        while (await cursor.hasNext()) {
          const doc = await cursor.next();
          batch.push(doc);
          
          if (batch.length >= config.sync.batchSize) {
            await destCol.insertMany(batch, { ordered: false });
            count += batch.length;
            log("debug", `Synced ${count} documents in ${dbName}.${collectionName}`);
            batch = [];
          }
        }
        
        // Insert remaining documents
        if (batch.length > 0) {
          await destCol.insertMany(batch, { ordered: false });
          count += batch.length;
        }
        
        log("info", `Completed syncing ${dbName}.${collectionName}: ${count} documents`);
        
        // Sync indexes
        await syncIndexes(srcClient, destClient, dbName, collectionName);
        
      } catch (error) {
        log("error", `Failed to sync ${dbName}.${collectionName}`, error);
      }
    }
  }
  
  log("info", "Initial full sync completed!");
}

// Handle change stream event
async function handleChange(change, srcClient, destClient) {
  try {
    const { operationType, ns, documentKey, fullDocument, updateDescription } = change;
    const { db: dbName, coll: collectionName } = ns;
    
    // Skip excluded databases/collections
    if (config.sync.excludeDatabases.includes(dbName)) return;
    if (config.sync.excludeCollections.some(pattern => collectionName.includes(pattern))) return;
    
    const destCol = destClient.db(dbName).collection(collectionName);
    
    switch (operationType) {
      case "insert":
        await destCol.updateOne(
          { _id: fullDocument._id },
          { $set: fullDocument },
          { upsert: true }
        );
        log("debug", `Inserted document in ${dbName}.${collectionName}`, { _id: fullDocument._id });
        break;
        
      case "update":
        await destCol.updateOne(
          { _id: documentKey._id },
          { $set: updateDescription.updatedFields },
          { upsert: true }
        );
        log("debug", `Updated document in ${dbName}.${collectionName}`, { _id: documentKey._id });
        break;
        
      case "replace":
        await destCol.updateOne(
          { _id: fullDocument._id },
          { $set: fullDocument },
          { upsert: true }
        );
        log("debug", `Replaced document in ${dbName}.${collectionName}`, { _id: fullDocument._id });
        break;
        
      case "delete":
        await destCol.deleteOne({ _id: documentKey._id });
        log("debug", `Deleted document in ${dbName}.${collectionName}`, { _id: documentKey._id });
        break;
        
      case "drop":
        await destClient.db(dbName).collection(collectionName).drop();
        log("info", `Dropped collection ${dbName}.${collectionName}`);
        break;
        
      case "dropDatabase":
        await destClient.db(dbName).dropDatabase();
        log("info", `Dropped database ${dbName}`);
        break;
        
      case "rename":
        const newName = change.to.coll;
        await destClient.db(dbName).collection(collectionName).rename(newName);
        log("info", `Renamed collection ${dbName}.${collectionName} to ${newName}`);
        break;
    }
    
    // Save resume token after successful operation
    await saveResumeToken(destClient, change._id);
    
  } catch (error) {
    log("error", "Failed to handle change", { change, error });
    throw error;
  }
}

// Main sync loop
async function startChangeStream(srcClient, destClient) {
  const resumeToken = await getResumeToken(destClient);
  
  const pipeline = [
    {
      $match: {
        operationType: {
          $in: ["insert", "update", "replace", "delete", "drop", "dropDatabase", "rename"]
        }
      }
    }
  ];
  
  const options = {
    fullDocument: "updateLookup"
  };
  
  if (resumeToken) {
    options.resumeAfter = resumeToken;
    log("info", "Resuming from previous token");
  } else {
    log("info", "Starting fresh change stream");
  }
  
  const changeStream = srcClient.watch(pipeline, options);
  
  log("info", "Change stream started. Listening for changes...");
  
  changeStream.on("change", async (change) => {
    try {
      await handleChange(change, srcClient, destClient);
    } catch (error) {
      log("error", "Error handling change, will retry", error);
    }
  });
  
  changeStream.on("error", (error) => {
    log("error", "Change stream error", error);
    process.exit(1); // Let systemd restart the service
  });
  
  changeStream.on("end", () => {
    log("warn", "Change stream ended unexpectedly");
    process.exit(1);
  });
  
  // Graceful shutdown
  process.on("SIGINT", async () => {
    log("info", "Received SIGINT, closing connections...");
    await changeStream.close();
    await srcClient.close();
    await destClient.close();
    process.exit(0);
  });
  
  process.on("SIGTERM", async () => {
    log("info", "Received SIGTERM, closing connections...");
    await changeStream.close();
    await srcClient.close();
    await destClient.close();
    process.exit(0);
  });
}

// Main function
async function main() {
  let srcClient, destClient;
  
  try {
    log("info", "MongoDB Sync Worker starting...");
    
    // Connect to source
    log("info", "Connecting to source MongoDB (27017)...");
    srcClient = new MongoClient(config.source.uri, config.source.options);
    await srcClient.connect();
    log("info", "Connected to source MongoDB");
    
    // Connect to destination
    log("info", "Connecting to destination MongoDB (27018)...");
    destClient = new MongoClient(config.destination.uri, config.destination.options);
    await destClient.connect();
    log("info", "Connected to destination MongoDB");
    
    // Check if initial sync is needed
    const resumeToken = await getResumeToken(destClient);
    if (!resumeToken) {
      log("info", "No resume token found, performing initial sync...");
      await initialSync(srcClient, destClient);
    } else {
      log("info", "Resume token found, skipping initial sync");
    }
    
    // Start change stream
    await startChangeStream(srcClient, destClient);
    
  } catch (error) {
    log("error", "Fatal error in main function", error);
    
    if (srcClient) await srcClient.close();
    if (destClient) await destClient.close();
    
    process.exit(1);
  }
}

// Run
main();
