const express = require("express");
const controller = require("../controllers/employeeJobs");

const router = express.Router();

router.post("/jobs", controller.submitJob);
router.post("/jobs/bulk", controller.submitBulkJobs);
router.get("/failures", controller.getFailedJobs);
router.get("/jobs/:jobId/state", controller.getJobState);
router.get("/jobs/:jobId", controller.getJob);
router.get("/stats", controller.getQueueStats);

module.exports = router;
