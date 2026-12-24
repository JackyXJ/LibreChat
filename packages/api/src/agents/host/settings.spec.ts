import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { readRunHostSettings } from './settings';

const folder = mkdtempSync(join(tmpdir(), 'run-host-'));
const tokenFile = join(folder, 'token');
const host = { url: 'http://runs:3081', webUrl: 'http://web:3080', tokenFile };

afterAll(() => rmSync(folder, { recursive: true, force: true }));

describe('readRunHostSettings', () => {
  it('changes nothing for a deployment that sets no host', () => {
    expect(readRunHostSettings(undefined, false)).toBeUndefined();
    expect(readRunHostSettings({}, false)).toBeUndefined();
  });

  it('accepts every line of the token file and sends the first', () => {
    writeFileSync(tokenFile, 'new-token\r\nold-token\n\n');
    expect(readRunHostSettings({ host }, true)).toEqual({
      tokens: ['new-token', 'old-token'],
      host: { url: 'http://runs:3081', token: 'new-token' },
      web: { url: 'http://web:3080', token: 'new-token' },
    });
  });

  it('refuses a setup in which the web process could not follow a run', () => {
    writeFileSync(tokenFile, 'token');
    expect(() => readRunHostSettings({ host }, false)).toThrow('USE_REDIS_STREAMS');
    expect(() => readRunHostSettings({ host, checkpointer: { type: 'memory' } }, true)).toThrow(
      'in-memory checkpointer',
    );
    writeFileSync(tokenFile, '\n');
    expect(() => readRunHostSettings({ host }, true)).toThrow('holds no token');
  });
});
