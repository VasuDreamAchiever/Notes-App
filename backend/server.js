require("dotenv").config({ path: require("path").join(__dirname, ".env") });
const express = require("express");
const cors = require("cors");
const { connectDB } = require("./config/db");
const { connectRedis } = require("./config/redis");
const os = require("os");
const notesRoutes = require("./routes/notes");
const employeeRoutes = require("./routes/employees");
const {
  startEmployeeInvalidationSubscriber,
} = require("./config/employeeLocalCache");

const app = express();
const PORT = process.env.PORT || 5000;

const instanceId = os.hostname();

// Middleware
app.use(cors());
app.use(express.json());
app.use((req, res, next) => {
  req.instanceId = instanceId;
  console.log(`[Instance: ${instanceId}] ${req.method} ${req.originalUrl}`);
  res.setHeader("X-Handled-By", instanceId);
  next();
});

// Routes
app.use("/api/notes", notesRoutes);
app.use("/api/employees", employeeRoutes);

app.get("/api/instance", (req, res) => {
  res.json({ instanceId });
});

// Root route
app.get("/", (req, res) => {
  res.send("vasu App API is running...");
});

// Start the server only after the database is available.
const startServer = async () => {
  await connectDB();
  await connectRedis();
  await startEmployeeInvalidationSubscriber();

  app.listen(PORT, () => {
    console.log(`[Instance: ${instanceId}] Server running on port ${PORT}`);
  });
};

startServer().catch((error) => {
  console.error("Error starting server:", error);
  process.exit(1);
});
