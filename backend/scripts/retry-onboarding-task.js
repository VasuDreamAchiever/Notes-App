require("dotenv").config({
  path: require("path").join(__dirname, "..", ".env"),
});

const { pool, connectDB } = require("../config/db");
const { closeOnboardingQueues } = require("../config/onboardingQueues");
const { closeOnboardingFlowProducer } = require("../services/onboardingFlowProducer");
const { retryOnboardingTask } = require("../services/onboardingRecovery");

async function main() {
  const [workflowId, taskType] = process.argv.slice(2);
  if (!workflowId || !taskType) {
    throw new Error(
      "Usage: npm run onboarding:retry -- <workflowId> <taskType>",
    );
  }
  await connectDB();
  const result = await retryOnboardingTask(workflowId, taskType);
  console.log(
    `[Onboarding recovery] Task retry submitted jobId=${result.jobId} state=${result.state}.`,
  );
}

main()
  .catch((error) => {
    console.error("[Onboarding recovery] Retry failed:", error);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await closeOnboardingQueues();
    } catch (error) {
      console.error("[Onboarding recovery] Queue shutdown failed:", error);
      process.exitCode = 1;
    }
    try {
      await closeOnboardingFlowProducer();
    } catch (error) {
      console.error("[Onboarding recovery] FlowProducer shutdown failed:", error);
      process.exitCode = 1;
    }
    try {
      await pool.end();
    } catch (error) {
      console.error("[Onboarding recovery] PostgreSQL shutdown failed:", error);
      process.exitCode = 1;
    }
  });
