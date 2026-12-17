db = db.getSiblingDB("ticket_db");
db.createCollection("tickets", {
  validator: { $jsonSchema: {
    bsonType: "object",
    required: ["status", "customer", "show", "seats", "amount"],
    properties: {
      status: { enum: ["ACTIVE", "REVOKED"] },
      customer: { bsonType: "object", required: ["name", "email"] },
      seats: { bsonType: "array", minItems: 1 }
    }
  } }
});
db.tickets.createIndex({ "customer.email": 1, issued_at: -1 });
db.tickets.createIndex({ "seats.qr": 1 }, { unique: true });
