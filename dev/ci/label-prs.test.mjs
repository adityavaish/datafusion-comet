// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  LABEL_WORKFLOW,
  TRIGGER_WORKFLOW,
  isLatestTriggerActionRequired,
  run,
} from './label-prs.mjs';

function makePr(number, overrides = {}) {
  const sha = overrides.sha ?? String(number).padStart(40, 'a');
  const branch = overrides.branch ?? `branch-${number}`;
  const forkOwner = overrides.forkOwner ?? 'contributor';
  const forkRepo = overrides.forkRepo ?? 'datafusion-comet';
  return {
    number,
    title: overrides.title ?? `fix: change ${number}`,
    user: { login: overrides.author ?? forkOwner },
    labels: (overrides.labels ?? []).map((name) => ({ name })),
    head: {
      sha,
      ref: branch,
      repo:
        overrides.headRepo === null
          ? null
          : {
              owner: { login: forkOwner },
              name: forkRepo,
              full_name: `${forkOwner}/${forkRepo}`,
            },
    },
  };
}

function makeTriggerRun(id, pr, overrides = {}) {
  return {
    id,
    event: overrides.event ?? 'pull_request',
    status: 'status' in overrides ? overrides.status : 'completed',
    conclusion: 'conclusion' in overrides ? overrides.conclusion : 'action_required',
    head_sha: overrides.head_sha ?? pr.head.sha,
    head_branch: overrides.head_branch ?? pr.head.ref,
    head_repository:
      overrides.head_repository === undefined ? pr.head.repo : overrides.head_repository,
    created_at: overrides.created_at ?? '2026-12-05T05:00:00Z',
  };
}

function harness({
  eventName = 'schedule',
  runId = 999,
  workflowRunPayload = null,
  previousSweeps = [],
  actionRequiredRuns = [],
  runsBySha = {},
  openPrs = [],
  labelsByPr = {},
  addLabelErrors = {},
  runsByShaErrors = {},
} = {}) {
  const addedLabels = [];
  const outputs = {};
  const failed = [];
  const calls = [];

  const github = {
    rest: {
      pulls: {
        list: async (params) => {
          calls.push(['pulls.list', params]);
          if (params.head) {
            const [owner, branch] = params.head.split(':');
            return {
              data: openPrs.filter(
                (pr) =>
                  pr.head.repo?.owner?.login.toLowerCase() === owner.toLowerCase() &&
                  pr.head.ref === branch,
              ),
            };
          }
          return { data: openPrs };
        },
      },
      actions: {
        listWorkflowRuns: async (params) => {
          calls.push(['actions.listWorkflowRuns', params]);
          if (params.workflow_id === LABEL_WORKFLOW) {
            return { data: { workflow_runs: previousSweeps } };
          }
          assert.equal(params.workflow_id, TRIGGER_WORKFLOW);
          if (params.head_sha) {
            if (runsByShaErrors[params.head_sha]) {
              throw new Error(runsByShaErrors[params.head_sha]);
            }
            return { data: { workflow_runs: runsBySha[params.head_sha] ?? [] } };
          }
          return { data: { workflow_runs: actionRequiredRuns } };
        },
      },
      issues: {
        listLabelsOnIssue: async ({ issue_number }) => {
          calls.push(['issues.listLabelsOnIssue', issue_number]);
          const pr = openPrs.find((item) => item.number === issue_number);
          const names = labelsByPr[issue_number] ?? (pr ? pr.labels.map((l) => l.name) : []);
          return { data: names.map((name) => ({ name })) };
        },
        addLabels: async ({ issue_number, labels }) => {
          calls.push(['issues.addLabels', issue_number, labels]);
          if (addLabelErrors[issue_number]) {
            throw new Error(addLabelErrors[issue_number]);
          }
          addedLabels.push({ issue_number, labels });
        },
      },
    },
    paginate: async (fn, params) => {
      const result = await fn(params);
      if (Array.isArray(result.data)) {
        return result.data;
      }
      return result.data.workflow_runs;
    },
  };

  const context = {
    eventName,
    runId,
    repo: { owner: 'apache', repo: 'datafusion-comet' },
    payload: workflowRunPayload ? { workflow_run: workflowRunPayload } : {},
  };

  const core = {
    info: () => {},
    setOutput: (name, value) => {
      outputs[name] = value;
    },
    setFailed: (message) => {
      failed.push(message);
    },
  };

  return { github, context, core, addedLabels, outputs, failed, calls };
}

test('isLatestTriggerActionRequired checks the newest run for the PR head', () => {
  const pr = makePr(10);
  const olderPending = makeTriggerRun(1, pr, { conclusion: 'action_required' });
  const newerApproved = makeTriggerRun(2, pr, { conclusion: 'success' });
  const newerInProgress = makeTriggerRun(3, pr, { status: 'in_progress', conclusion: null });
  const newerPending = makeTriggerRun(4, pr, { conclusion: 'action_required' });

  assert.equal(isLatestTriggerActionRequired([olderPending], pr), true);
  assert.equal(isLatestTriggerActionRequired([olderPending, newerApproved], pr), false);
  assert.equal(isLatestTriggerActionRequired([olderPending, newerInProgress], pr), false);
  assert.equal(isLatestTriggerActionRequired([newerApproved, newerPending], pr), true);
  assert.equal(
    isLatestTriggerActionRequired([makeTriggerRun(5, pr, { status: 'action_required', conclusion: null })], pr),
    true,
  );
  assert.equal(isLatestTriggerActionRequired([], pr), false);
});

test('workflow_run path labels a single matching PR and outputs its number', async () => {
  const pr = makePr(42, { title: 'feat: add support' });
  const env = harness({
    eventName: 'workflow_run',
    workflowRunPayload: makeTriggerRun(100, pr, { conclusion: 'success' }),
    openPrs: [pr],
  });

  await run(env);

  assert.deepEqual(env.addedLabels, [{ issue_number: 42, labels: ['enhancement'] }]);
  assert.deepEqual(env.outputs, { numbers: '42' });
  assert.deepEqual(env.failed, []);
});

test('workflow_run skips dependabot type labels but still outputs PR number for path labeling', async () => {
  const pr = makePr(43, {
    title: 'chore(deps): bump actions',
    author: 'dependabot[bot]',
    forkOwner: 'apache',
    labels: ['dependencies'],
  });
  const env = harness({
    eventName: 'workflow_run',
    workflowRunPayload: makeTriggerRun(101, pr, { conclusion: 'success' }),
    openPrs: [pr],
  });

  await run(env);

  assert.deepEqual(env.addedLabels, []);
  assert.deepEqual(env.outputs, { numbers: '43' });
});

test('incremental scheduled sweep exits early without listing PRs when no new action_required runs exist', async () => {
  const env = harness({
    eventName: 'schedule',
    previousSweeps: [{ id: 500, created_at: '2026-12-05T04:41:00Z' }],
    actionRequiredRuns: [],
    openPrs: [makePr(10)],
  });

  await run(env);

  assert.deepEqual(env.addedLabels, []);
  assert.deepEqual(env.outputs, {});
  assert.equal(
    env.calls.some(([name]) => name === 'pulls.list'),
    false,
  );
  const triggerQuery = env.calls.find(
    ([name, params]) => name === 'actions.listWorkflowRuns' && params.workflow_id === TRIGGER_WORKFLOW,
  );
  assert.equal(triggerQuery[1].created, '>=2026-12-05T04:41:00Z');
});

test('incremental scheduled sweep labels only open PRs whose current head is still action_required', async () => {
  const pending1 = makePr(7705, { title: 'fix: handle null', labels: [] });
  const pendingPushed = makePr(7706, {
    title: 'perf(shuffle): reuse buffer',
    labels: ['area:scan'],
  });
  const alreadyApproved = makePr(7707, { title: 'fix: approved later', labels: [] });
  const staleShaPr = makePr(7708, { title: 'fix: newer commit pushed', labels: [] });
  const closedPr = makePr(7709, { title: 'fix: closed PR', labels: [] });

  const env = harness({
    eventName: 'schedule',
    previousSweeps: [{ id: 500, created_at: '2026-12-05T04:41:00Z' }],
    actionRequiredRuns: [
      makeTriggerRun(10, pending1),
      makeTriggerRun(11, pendingPushed),
      makeTriggerRun(12, alreadyApproved),
      makeTriggerRun(13, staleShaPr, { head_sha: 'b'.repeat(40) }),
      makeTriggerRun(14, closedPr),
    ],
    openPrs: [pending1, pendingPushed, alreadyApproved, staleShaPr],
    runsBySha: {
      [pending1.head.sha]: [makeTriggerRun(10, pending1)],
      [pendingPushed.head.sha]: [makeTriggerRun(11, pendingPushed)],
      [alreadyApproved.head.sha]: [
        makeTriggerRun(12, alreadyApproved),
        makeTriggerRun(15, alreadyApproved, { conclusion: 'success' }),
      ],
    },
  });

  await run(env);

  assert.deepEqual(env.addedLabels, [
    { issue_number: 7705, labels: ['bug'] },
    { issue_number: 7706, labels: ['enhancement', 'performance'] },
  ]);
  assert.deepEqual(env.outputs, { numbers: '7705\n7706' });
  assert.deepEqual(env.failed, []);
});

test('first scheduled sweep (no previous run) catches up unlabeled open fork PRs only', async () => {
  const unlabeledPending = makePr(7740, { title: 'feat: new expr', labels: [] });
  const unlabeledApproved = makePr(7741, { title: 'Add something', labels: [] });
  const alreadyLabeledPending = makePr(7742, {
    title: 'fix: already triaged',
    labels: ['bug'],
  });
  const sameRepoUnlabeled = makePr(7743, {
    title: 'fix: committer branch',
    forkOwner: 'apache',
    labels: [],
  });

  const env = harness({
    eventName: 'schedule',
    previousSweeps: [],
    openPrs: [unlabeledPending, unlabeledApproved, alreadyLabeledPending, sameRepoUnlabeled],
    runsBySha: {
      [unlabeledPending.head.sha]: [makeTriggerRun(20, unlabeledPending)],
      [unlabeledApproved.head.sha]: [
        makeTriggerRun(21, unlabeledApproved, { conclusion: 'success' }),
      ],
    },
  });

  await run(env);

  assert.deepEqual(env.addedLabels, [{ issue_number: 7740, labels: ['enhancement'] }]);
  assert.deepEqual(env.outputs, { numbers: '7740' });
  assert.deepEqual(env.failed, []);
});

test('workflow_dispatch runs unlabeled catch-up sweep without querying previous schedule runs', async () => {
  const unlabeledPending = makePr(7750, { title: 'docs: clarify ci', labels: [] });
  const env = harness({
    eventName: 'workflow_dispatch',
    openPrs: [unlabeledPending],
    runsBySha: {
      [unlabeledPending.head.sha]: [makeTriggerRun(30, unlabeledPending)],
    },
  });

  await run(env);

  assert.deepEqual(env.addedLabels, [{ issue_number: 7750, labels: ['documentation'] }]);
  assert.deepEqual(env.outputs, { numbers: '7750' });
  assert.equal(
    env.calls.some(
      ([name, params]) => name === 'actions.listWorkflowRuns' && params.workflow_id === LABEL_WORKFLOW,
    ),
    false,
  );
});

test('sweep continues past a single PR error, outputs succeeded PRs, and marks the run failed', async () => {
  const failingPr = makePr(7760, { title: 'fix: api error', labels: [] });
  const healthyPr = makePr(7761, { title: 'test: add coverage', labels: [] });
  const env = harness({
    eventName: 'schedule',
    previousSweeps: [{ id: 500, created_at: '2026-12-05T04:41:00Z' }],
    actionRequiredRuns: [makeTriggerRun(40, failingPr), makeTriggerRun(41, healthyPr)],
    openPrs: [failingPr, healthyPr],
    runsBySha: {
      [failingPr.head.sha]: [makeTriggerRun(40, failingPr)],
      [healthyPr.head.sha]: [makeTriggerRun(41, healthyPr)],
    },
    addLabelErrors: { 7760: '502 Bad Gateway' },
  });

  await run(env);

  assert.deepEqual(env.addedLabels, [{ issue_number: 7761, labels: ['enhancement', 'test'] }]);
  assert.deepEqual(env.outputs, { numbers: '7761' });
  assert.deepEqual(env.failed, ['#7760: 502 Bad Gateway']);
});

test('handles deleted forks, case-insensitive repo names, and skips current runId in previous sweeps', async () => {
  const pr = makePr(7770, {
    title: 'ci: tighten labeler',
    forkOwner: 'Contributor',
    forkRepo: 'DataFusion-Comet',
  });
  const deletedForkRun = {
    id: 50,
    event: 'pull_request',
    status: 'completed',
    conclusion: 'action_required',
    head_sha: 'c'.repeat(40),
    head_branch: 'gone',
    head_repository: null,
  };
  const lowercaseRun = makeTriggerRun(51, pr, {
    head_repository: {
      owner: { login: 'contributor' },
      name: 'datafusion-comet',
      full_name: 'contributor/datafusion-comet',
    },
  });

  const env = harness({
    eventName: 'schedule',
    runId: 600,
    previousSweeps: [
      { id: 600, created_at: '2026-12-05T05:11:00Z' },
      { id: 599, created_at: '2026-12-05T04:41:00Z' },
    ],
    actionRequiredRuns: [deletedForkRun, lowercaseRun],
    openPrs: [makePr(7769, { headRepo: null }), pr],
    runsBySha: {
      [pr.head.sha]: [lowercaseRun],
    },
  });

  await run(env);

  const triggerQuery = env.calls.find(
    ([name, params]) => name === 'actions.listWorkflowRuns' && params.workflow_id === TRIGGER_WORKFLOW,
  );
  assert.equal(triggerQuery[1].created, '>=2026-12-05T04:41:00Z');
  assert.deepEqual(env.addedLabels, [{ issue_number: 7770, labels: ['enhancement', 'build'] }]);
  assert.deepEqual(env.outputs, { numbers: '7770' });
  assert.deepEqual(env.failed, []);
});

test('workflow_run exits cleanly when head_repository is null', async () => {
  const env = harness({
    eventName: 'workflow_run',
    workflowRunPayload: {
      id: 102,
      event: 'pull_request',
      head_sha: 'd'.repeat(40),
      head_branch: 'deleted',
      head_repository: null,
    },
  });

  await run(env);

  assert.deepEqual(env.addedLabels, []);
  assert.deepEqual(env.outputs, {});
  assert.deepEqual(env.failed, []);
});
