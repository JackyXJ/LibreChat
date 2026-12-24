/**
 * Executes agent runs for a web process that hands them over (`endpoints.agents.host`). It
 * answers only holders of the service token, serves no page, and creates no queued work itself.
 */
require('../config/credentials');

const telemetry = require('./telemetry');
const path = require('path');
require('module-alias')({ base: path.resolve(__dirname, '..') });
const express = require('express');
const { logger, runAsSystem } = require('@librechat/data-schemas');
const {
  isEnabled,
  onlyQueued,
  cacheConfig,
  createMetrics,
  ioredisClient,
  ErrorController,
  keyRunContext,
  createRunIntake,
  keyvRedisClient,
  withSourceIdentity,
  isShutdownInProgress,
  runFailureShutdown,
  createAzureReplacer,
  getAgentCheckpointer,
  requireServiceToken,
  performStartupChecks,
  registerShutdownTask,
  createRunQueueClient,
  setupGracefulShutdown,
  createReadinessHandler,
  waitForKeyvRedisClient,
  configureServerTimeouts,
  loadConfiguredToolApprovalHooks,
  configureFileConfigRegexEngine,
  handleUncaughtErrors,
  createProductTrackingMiddleware,
  configureMessageFilterRegexValidator,
} = require('@librechat/api');
const { connectDb } = require('~/db');
const db = require('~/models');
const initializeOAuthReconnectManager = require('./services/initializeOAuthReconnectManager');
const { capabilityContextMiddleware } = require('./middleware/roles/capabilities');
const {
  stopAgentTriggerService,
  enqueueAgentTrigger,
  initializeAgentTriggerService,
  isAgentTriggerServiceReady,
} = require('./services/Agents/triggers');
const {
  admitBackgroundResponse,
  initializeBackgroundResponses,
  configureBackgroundResponseQueue,
} = require('./services/Responses');
const { configureGenerationStreams, startRuntime } = require('./services/runtime');
const { closeArtifactChecker } = require('./services/Exhibits');
const { attachAuditPolicy, getAppConfig } = require('./services/Config');
const initializeMCPs = require('./services/initializeMCPs');
const { getAccessibleMCPServers } = require('./services/MCP');
const { readHostSettings } = require('./services/Agents/host');

configureFileConfigRegexEngine();
configureMessageFilterRegexValidator();

const app = express();
let ready = false;

const start = async () => {
  await waitForKeyvRedisClient();
  const { metricsMiddleware, metricsRouter } = createMetrics();
  await connectDb();
  const appConfig = await getAppConfig({ baseOnly: true });
  const agents = appConfig?.endpoints?.agents;

  app.disable('x-powered-by');
  app.set('json replacer', createAzureReplacer(process.env));
  registerShutdownTask('artifact checker', closeArtifactChecker, { phase: 'pre-drain' });
  /* Also tells history reads here to check for an edit that the web process is publishing. */
  registerShutdownTask(
    'playground history recovery',
    db.startPlaygroundRecovery(
      appConfig?.config?.messages?.playgroundRepairBatchSize,
      appConfig?.interfaceConfig?.playground,
    ),
  );
  await startRuntime(app, appConfig);
  await loadConfiguredToolApprovalHooks(appConfig, { basePath: path.resolve(__dirname, '../..') });
  await runAsSystem(() => performStartupChecks(appConfig));
  configureGenerationStreams(appConfig);

  const settings = readHostSettings(appConfig);
  if (!settings) throw new Error('endpoints.agents.host is not configured');

  /* Loaded late, as in the web process: their rate limiters read `rateLimits` as they load. */
  const { chatCompletion, response } = require('./routes/agents/execution');
  const { checkRemoteAgentsFeature } = require('./routes/agents/middleware');
  const {
    checkBan,
    agentRunLimiters,
    configMiddleware,
    requireTermsAcceptance,
  } = require('./middleware');
  const tracking = createProductTrackingMiddleware(appConfig.config?.telemetry);
  const intake = createRunIntake({
    admitWorker: admitBackgroundResponse,
    findUser: async (id) => withSourceIdentity(await db.findUser({ _id: id })),
  });

  app.get('/livez', (_req, res) => res.status(200).send('OK'));
  app.get(
    '/readyz',
    createReadinessHandler(
      () => ready,
      { useRedis: cacheConfig.USE_REDIS, ioredis: ioredisClient, keyv: keyvRedisClient },
      { isDraining: isShutdownInProgress },
    ),
  );
  app.use('/metrics', metricsRouter);
  app.use(requireServiceToken(settings.tokens));
  app.use(metricsMiddleware);
  app.use(express.json({ limit: '4mb' }));
  if (telemetry.enabled) app.use(telemetry.telemetryMiddleware);
  app.use(capabilityContextMiddleware);
  app.use(attachAuditPolicy);

  app.post(
    '/api/agents/v1/chat/completions',
    intake('chat.completions'),
    tracking,
    configMiddleware,
    keyRunContext,
    ...chatCompletion,
  );
  app.post(
    '/api/agents/v1/responses',
    intake('responses'),
    tracking,
    ...onlyQueued([checkBan, requireTermsAcceptance]),
    configMiddleware,
    ...onlyQueued([checkRemoteAgentsFeature]),
    keyRunContext,
    ...onlyQueued(agentRunLimiters),
    ...response,
  );

  if (telemetry.enabled) app.use(telemetry.telemetryErrorMiddleware);
  app.use(ErrorController);

  configureBackgroundResponseQueue({
    enqueue: enqueueAgentTrigger,
    isReady: isAgentTriggerServiceReady,
  });
  registerShutdownTask('agent trigger service', stopAgentTriggerService, {
    phase: 'pre-drain',
    priority: 105,
  });

  const { PORT, HOST } = process.env;
  const server = app.listen(Number(PORT) || 3081, HOST || 'localhost');
  configureServerTimeouts(server);
  setupGracefulShutdown(server);
  await new Promise((resolve, reject) => {
    server.once('listening', resolve);
    server.once('error', reject);
  });
  await runAsSystem(async () => {
    await initializeMCPs();
    await initializeOAuthReconnectManager();
  });
  initializeBackgroundResponses(server.address());
  await initializeAgentTriggerService({
    producer: createRunQueueClient(settings.web),
    getAccessibleMCPServers,
    completionSettleMs: agents.backgroundTasks?.completionSettleMs,
    completionResultBatchSize: agents.backgroundTasks?.completionResultBatchSize,
    completionReceiptBatching: agents.backgroundTasks?.completionReceiptBatching,
    idlePolling: agents.eventDriven?.idlePolling,
  });
  await getAgentCheckpointer(agents.checkpointer);
  ready = true;
  logger.info(`Agent host listening on port ${server.address().port}`);
};

start().catch(async (error) => {
  logger.error('Failed to start the agent host:', error);
  await runFailureShutdown({ fallbackCleanup: [closeArtifactChecker] });
  process.exit(1);
});

/* One run's stray error must not end the others here. */
handleUncaughtErrors({ keepRunning: isEnabled(process.env.CONTINUE_ON_UNCAUGHT_EXCEPTION) });
