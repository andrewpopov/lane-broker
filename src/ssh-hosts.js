import { createHmac } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

// Port 443 passes networks that block 22; HostKeyAlias makes the one pinned github.com line serve every alias.
export const SSH_HOST_NAME = 'ssh.github.com';
export const SSH_PORT = 443;
// GitHub's published ed25519 host key, the same line as agent-fleet's infra/node/node-bootstrap.sh.
export const GITHUB_KNOWN_HOST = 'github.com ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl';

const BEGIN = '# lane-broker repos: begin ';
const END = '# lane-broker repos: end ';

export const keyPathOf = (home, repo) => path.join(home, '.ssh', `${repo}_ro`);
export const sshConfigOf = (home) => path.join(home, '.ssh', 'config');
export const knownHostsOf = (home) => path.join(home, '.ssh', 'known_hosts');
export const aliasOf = (repo) => `github-${repo.replaceAll('_', '-')}`;
const expand = (home, file) => (file.startsWith('~/') ? path.join(home, file.slice(1)) : file);

export function repoBlock(home, repo, alias = aliasOf(repo)) {
  return {
    marker: repo,
    alias,
    key: keyPathOf(home, repo),
    settings: [`HostName ${SSH_HOST_NAME}`, `Port ${SSH_PORT}`, 'HostKeyAlias github.com', 'User git', `IdentityFile ~/.ssh/${repo}_ro`, 'IdentitiesOnly yes', 'BatchMode yes', 'StrictHostKeyChecking yes'],
  };
}

const blockText = ({ marker, alias, settings }) => [`${BEGIN}${marker}`, `Host ${alias}`, ...settings.map((line) => `  ${line}`), `${END}${marker}`].join('\n');

function managedRegions(lines) {
  const regions = [];
  let open;
  for (const [index, line] of lines.entries()) {
    if (line.startsWith(BEGIN)) {
      if (open) return null;
      open = { marker: line.slice(BEGIN.length), start: index };
    } else if (line.startsWith(END)) {
      if (!open || line.slice(END.length) !== open.marker) return null;
      regions.push({ ...open, end: index });
      open = undefined;
    }
  }
  return open ? null : regions;
}

const hostLineNames = (line, alias) => /^\s*Host\s+(.+?)\s*$/i.exec(line)?.[1].split(/\s+/).includes(alias) ?? false;

function handBlocks(lines, alias) {
  const found = [];
  let current;
  let owned = false;
  for (const line of lines) {
    if (line.startsWith(BEGIN)) {
      owned = true;
      current = undefined;
    }
    if (!owned && /^\s*(?:Host|Match)\s/i.test(line)) {
      current = hostLineNames(line, alias) ? { identityFiles: [] } : undefined;
      if (current) found.push(current);
    } else if (!owned && current) {
      const identity = /^\s*IdentityFile\s+(\S+)/i.exec(line);
      if (identity) current.identityFiles.push(identity[1]);
    }
    if (line.startsWith(END)) owned = false;
  }
  return found;
}

// ok, write (the whole new text) or conflict; a hand-written block is kept when it uses the block's key, and never changed.
export function planSshBlock(text, block, home) {
  const lines = text.split('\n');
  const regions = managedRegions(lines);
  const own = regions?.filter(({ marker }) => marker === block.marker) ?? [];
  if (regions === null || own.length > 1) return { kind: 'conflict', detail: `${sshConfigOf(home)} has unbalanced lane-broker markers${regions === null ? '' : ` for ${block.marker}`}; it is not changed` };
  const elsewhere = regions.find(({ marker, start, end }) => marker !== block.marker && lines.slice(start + 1, end).some((line) => hostLineNames(line, block.alias)));
  if (elsewhere) return { kind: 'conflict', detail: `${sshConfigOf(home)} already declares Host ${block.alias} in the lane-broker region ${elsewhere.marker}; it is not changed` };
  if (own.length === 1) {
    const next = [...lines.slice(0, own[0].start), blockText(block), ...lines.slice(own[0].end + 1)].join('\n');
    return next === text ? { kind: 'ok' } : { kind: 'write', text: next };
  }
  const hand = handBlocks(lines, block.alias);
  if (hand.length > 0) {
    const usesKey = hand.every((found) => found.identityFiles[0] !== undefined && expand(home, found.identityFiles[0]) === block.key);
    return usesKey
      ? { kind: 'ok', note: `a hand-written Host ${block.alias} block already uses ${block.key}` }
      : { kind: 'conflict', detail: `${sshConfigOf(home)} has a hand-written Host ${block.alias} block that does not use ${block.key}; it is not changed` };
  }
  const body = text === '' || text.endsWith('\n') ? text : `${text}\n`;
  return { kind: 'write', text: `${body}${body === '' ? '' : '\n'}${blockText(block)}\n` };
}

const globMatches = (pattern, host) => new RegExp(`^${pattern.replace(/[.+^${}()|[\]\\]/g, '\\$&').replaceAll('*', '.*').replaceAll('?', '.')}$`, 'i').test(host);

function namesHost(hosts, host) {
  if (hosts.startsWith('|1|')) {
    const [, , salt, hash] = hosts.split('|');
    return salt !== undefined && hash !== undefined && createHmac('sha1', Buffer.from(salt, 'base64')).update(host).digest('base64') === hash;
  }
  const patterns = hosts.split(',');
  return !patterns.some((pattern) => pattern.startsWith('!') && globMatches(pattern.slice(1), host)) && patterns.some((pattern) => !pattern.startsWith('!') && globMatches(pattern, host));
}

// pinned: exactly this line and no other key of its type for the host. different: another same-type key, a matching @cert-authority, or a @revoked of this key.
export function hostKeyState(home, pinned = GITHUB_KNOWN_HOST) {
  const [host, wantedType, wantedBlob] = pinned.split(' ');
  let text;
  try {
    text = fs.readFileSync(knownHostsOf(home), 'utf8');
  } catch (err) {
    if (err.code === 'ENOENT') return 'absent';
    throw err;
  }
  let exact = false;
  let other = false;
  for (const line of text.split('\n')) {
    const fields = line.trim().split(/\s+/);
    if (!fields[0] || fields[0].startsWith('#')) continue;
    const marked = fields[0].startsWith('@');
    const [hosts, type, blob] = marked ? fields.slice(1) : fields;
    if (hosts === undefined || !namesHost(hosts, host)) continue;
    if (marked) {
      if (fields[0] === '@cert-authority' || (type === wantedType && blob === wantedBlob)) other = true;
    } else if (type === wantedType) {
      if (blob === wantedBlob) exact = true;
      else other = true;
    }
  }
  return other ? 'different' : exact ? 'pinned' : 'absent';
}

export function withPinnedHost(home, pinned = GITHUB_KNOWN_HOST) {
  let held = '';
  try {
    held = fs.readFileSync(knownHostsOf(home), 'utf8');
  } catch (err) {
    if (err.code !== 'ENOENT') throw err;
  }
  return `${held}${held === '' || held.endsWith('\n') ? '' : '\n'}${pinned}\n`;
}
