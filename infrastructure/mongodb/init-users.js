const fs = require("fs");
const database = db.getSiblingDB("creator_intelligence");

database.createUser({
    user: "pipeline_writer",
    pwd: fs.readFileSync("/run/secrets/mongo_writer", "utf8").trim(),
    roles: [
        { role: "readWrite", db: "creator_intelligence" }
    ]
});

database.createUser({
    user: "dashboard_reader",
    pwd: fs.readFileSync("/run/secrets/mongo_reader", "utf8").trim(),
    roles: [
        { role: "read", db: "creator_intelligence" }
    ]
});

print("MongoDB application users initialized.");
