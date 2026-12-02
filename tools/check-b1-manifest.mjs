import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { readFile, realpath, stat } from 'node:fs/promises';
import { dirname, isAbsolute, relative, resolve, sep } from 'node:path';

const help = `사용법: node check-b1-manifest.mjs <manifest.json> [파일 기준 디렉터리]

파일 기준 디렉터리의 기본값은 manifest.json이 있는 폴더입니다.
manifest 예시:
{
  "window": {
    "start": "2026-11-25T01:00:00Z",
    "end": "2026-11-25T02:00:00Z"
  },
  "operating_history_version": "history-20261125-v1",
  "files": [
    { "path": "metering/part-001.parquet", "sha256": "<64자리 SHA-256>" }
  ]
}

시각은 UTC 오프셋이나 Z가 포함된 ISO 8601을 사용합니다(밀리초까지).
종료 코드: 0 검사 통과, 1 파일 검사 보류, 2 manifest 또는 실행 인자 오류`;

function normalizeTimestamp(value, field) {
  const match = typeof value === 'string'
    ? /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.\d{1,3})?(?:Z|[+-]\d{2}:\d{2})$/.exec(value)
    : null;
  if (match) {
    const instant = new Date(value);
    const calendarTime = new Date(`${match[1]}Z`);
    if (Number.isFinite(instant.getTime()) && Number.isFinite(calendarTime.getTime())
        && calendarTime.toISOString().startsWith(`${match[1]}.`)) {
      return instant.toISOString();
    }
  }
  throw new Error(`${field}: 시간대가 포함된 유효한 시각이 필요합니다.`);
}

function normalizeManifest(manifest) {
  const start = normalizeTimestamp(manifest?.window?.start, 'window.start');
  const end = normalizeTimestamp(manifest?.window?.end, 'window.end');
  if (Date.parse(start) >= Date.parse(end)) {
    throw new Error('window.start는 window.end보다 앞서야 합니다.');
  }

  const historyVersion = manifest?.operating_history_version;
  if (typeof historyVersion !== 'string' || !historyVersion.trim()) {
    throw new Error('operating_history_version이 필요합니다.');
  }
  if (!Array.isArray(manifest.files) || manifest.files.length === 0) {
    throw new Error('files에 검사할 파일을 하나 이상 넣어주세요.');
  }

  const paths = new Set();
  const files = manifest.files.map((file, index) => {
    const { path, sha256 } = file ?? {};
    if (typeof path !== 'string' || path.includes('\\') || path.includes('\0')
        || path.split('/').some((part) => part === '' || part === '.' || part === '..')) {
      throw new Error(`files[${index}].path: 기준 디렉터리 아래의 상대 경로가 필요합니다.`);
    }
    if (paths.has(path)) {
      throw new Error(`files[${index}].path: 경로가 중복됩니다. (${path})`);
    }
    paths.add(path);
    if (typeof sha256 !== 'string' || sha256.length !== 64 || !/^[a-f\d]+$/i.test(sha256)) {
      throw new Error(`files[${index}].sha256: 64자리 16진수 SHA-256이 필요합니다.`);
    }
    return { path, sha256: sha256.toLowerCase() };
  });
  files.sort((left, right) => {
    if (left.path === right.path) return 0;
    return left.path < right.path ? -1 : 1;
  });
  return { window: { start, end }, operating_history_version: historyVersion, files };
}

async function inspectFile(root, file, seen) {
  try {
    const path = await realpath(resolve(root, file.path));
    const fromRoot = relative(root, path);
    if (!fromRoot || fromRoot === '..' || fromRoot.startsWith(`..${sep}`) || isAbsolute(fromRoot)) {
      return { reason: 'outside_file_root' };
    }
    if (!(await stat(path)).isFile()) return { reason: 'not_a_regular_file' };
    if (seen.has(path)) return { reason: 'duplicate_resolved_path' };
    seen.add(path);

    const hash = createHash('sha256');
    for await (const chunk of createReadStream(path)) hash.update(chunk);
    const actual = hash.digest('hex');
    if (actual !== file.sha256) {
      return { reason: 'sha256_mismatch', expected: file.sha256, actual };
    }
    return null;
  } catch (error) {
    if (error.code === 'ENOENT' || error.code === 'ENOTDIR') return { reason: 'missing_file' };
    return { reason: 'unreadable_file', detail: error.code ?? error.message };
  }
}

function printResult(result, exitCode) {
  console.log(JSON.stringify(result, null, 2));
  process.exitCode = exitCode;
}

async function main(args) {
  if (args.length === 1 && ['--help', '-h'].includes(args[0])) {
    console.log(help);
    return;
  }
  if (args.length < 1 || args.length > 2 || args.some((arg) => arg.startsWith('-'))) {
    console.error(help);
    process.exitCode = 2;
    return;
  }

  let input;
  let root;
  try {
    const [manifestPath, fileRoot = dirname(resolve(manifestPath))] = args;
    input = normalizeManifest(JSON.parse(await readFile(manifestPath, 'utf8')));
    root = await realpath(fileRoot);
    if (!(await stat(root)).isDirectory()) throw new Error('파일 기준 경로는 디렉터리여야 합니다.');
  } catch (error) {
    printResult({ status: 'invalid_manifest', reason: error.message }, 2);
    return;
  }

  const issues = [];
  const seen = new Set();
  for (const file of input.files) {
    const issue = await inspectFile(root, file, seen);
    if (issue) issues.push({ path: file.path, ...issue });
  }
  if (issues.length) {
    printResult({ status: 'blocked', issues }, 1);
    return;
  }

  // The ID identifies the input only. Airflow can record a separate ID for each run.
  const inputId = createHash('sha256').update(JSON.stringify(input)).digest('hex');
  printResult({
    status: 'ready',
    input_id: `sha256:${inputId}`,
    window: input.window,
    operating_history_version: input.operating_history_version,
    file_count: input.files.length,
  }, 0);
}

await main(process.argv.slice(2));
