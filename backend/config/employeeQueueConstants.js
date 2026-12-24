const EMPLOYEE_QUEUE_NAME = "employee-background-jobs";
const EMPLOYEE_JOB_TYPES = Object.freeze({
  PDF: "employee-pdf",
  WELCOME_EMAIL: "welcome-email",
});

module.exports = {
  EMPLOYEE_QUEUE_NAME,
  EMPLOYEE_JOB_TYPES,
};
