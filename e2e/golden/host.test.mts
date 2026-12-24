import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ask, received, Remote, ROUTES } from './remote.mts';
import { Case, setup } from './harness.mts';
import { Gate } from './timeline.mts';
import { at } from './json.mts';

/**
 * API runs in a process of their own. What such a run does is compared with the recordings by
 * `npm run e2e:golden:host`; these cases show that it does happen there, and what its caller is
 * told when that process is not.
 */
const harness = setup({ redis: true, host: true });
const remote = new Remote(harness);
const PATHS = ['/api/agents/v1/chat/completions', '/api/agents/v1/responses'];

for (const route of ROUTES) {
  test(`${route}: a run whose process dies is cut off and not sent again`, async () => {
    harness.provider.clear();
    harness.timeline.clear();
    const run = new Case(harness);
    const agent = await run.agent('main');
    const hold = new Gate();
    run.script('main', { text: ['Half an answer'], hold });
    const stream = await remote.open(route, ask(route, agent, 'Hi'));
    await harness.timeline.reached('provider', 'golden-main held');
    await harness.server.killHost();
    await stream.ended;
    hold.open();

    assert.equal(stream.frames.at(-1)?.event, 'connection lost', JSON.stringify(received(stream)));
    assert.equal(harness.provider.attempts.length, 1);
  });

  test(`${route}: without that process nothing starts, and the app still answers`, async () => {
    harness.provider.clear();
    const agent = await new Case(harness).agent('main');
    const reply = await remote.post(route, ask(route, agent, 'Hi'));

    assert.equal(reply.status, 503);
    assert.equal(at(reply.body, 'error', 'code'), 'agent_host_unavailable');
    assert.equal(harness.provider.attempts.length, 0);
    assert.equal((await harness.client.send('/readyz')).status, 200);
  });

  test(`${route}: runs work again once it is back`, async () => {
    await harness.server.startHost();
    harness.provider.clear();
    const run = new Case(harness);
    const agent = await run.agent('main');
    run.script('main', { text: ['Back'] });
    assert.equal((await remote.post(route, ask(route, agent, 'Hi'))).status, 200);
  });
}

/**
 * Playground edits are published by the web process while a run may be reading the same chat. The
 * fence that keeps such a read whole is turned on when a process starts, so no recording shows it
 * missing; its own read of the conversation does.
 */
test('a run there checks its history for an edit that is being published', async () => {
  harness.provider.clear();
  const run = new Case(harness);
  const agent = await run.agent('main');
  run.script('main', { text: ['Done'] });
  const { db } = harness.store;
  await db.command({ profile: 2 });
  try {
    const body = ask('responses', agent, 'Hi', { store: true });
    assert.equal((await remote.post('responses', body)).status, 200);
  } finally {
    await db.command({ profile: 0 });
  }
  const checks = await db
    .collection('system.profile')
    .find({
      ns: `${db.databaseName}.conversations`,
      'command.projection.playgroundReceipt': 1,
    })
    .toArray();
  assert.ok(checks.length > 0);
});

test('it answers nobody without the service token, a user with a valid key included', async () => {
  harness.provider.clear();
  for (const path of PATHS) {
    for (const authorization of ['', `Bearer ${harness.owner.key}`]) {
      const response = await fetch(`${harness.server.host}${path}`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization },
        body: '{}',
      });
      assert.equal(response.status, 401);
    }
  }
  assert.equal(harness.provider.attempts.length, 0);
});

test('the web process queues work only for the holder of the token', async () => {
  for (const path of ['/api/agents/host/queue', '/api/agents/host/wake']) {
    const reply = await harness.client.send(path, { token: harness.owner.token, body: {} });
    assert.equal(reply.status, 401);
  }
});
