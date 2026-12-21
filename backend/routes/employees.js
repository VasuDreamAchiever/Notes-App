const express = require("express");
const employeeController = require("../controllers/employees");

const router = express.Router();

router.get("/", employeeController.listEmployees);
router.get("/department/:department", employeeController.listEmployeesByDepartment);
router.get("/dashboard/summary", employeeController.getDashboardSummary);
router.get("/:id", employeeController.getEmployeeById);
router.post("/", employeeController.createEmployee);
router.patch("/:id", employeeController.updateEmployee);
router.delete("/:id", employeeController.deleteEmployee);

module.exports = router;
