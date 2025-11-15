// config.js

// 1. Tải các biến môi trường từ file .env
require('dotenv').config();

module.exports = {
  // MongoDB Source (Replica Set)
  source: {
    uri: process.env.MONGO_SOURCE_URI,
    options: {
      serverSelectionTimeoutMS: 30000,
      socketTimeoutMS: 60000
    }
  },

  // MongoDB Destination (Standalone)
  destination: {
    uri: process.env.MONGO_DESTINATION_URI,
    options: {
    }
  },

  // Sync Configuration
  sync: {
    // Databases to exclude from sync
    excludeDatabases: ["admin", "local", "config"],
    
    // Collections to exclude (global pattern)
    excludeCollections: ["system.profile", "system.users"],
    
    // Batch size for initial sync
    batchSize: 1000,
    
    // Token database
    tokenDatabase: "syncdb",
    tokenCollection: "tokens"
  },

  // Logging
  logging: {
    level: "info", // debug, info, warn, error
    file: "/var/log/mongodb-sync/sync.log"
  }
};
