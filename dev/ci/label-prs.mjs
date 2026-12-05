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

// Pull request lookup, title-prefix labeling, and scheduled sweep for
// .github/workflows/label_prs.yml. Tested by dev/ci/label-prs.test.mjs.

import { typeLabelsToAdd } from './pr-type-label.mjs';

export const TRIGGER_WORKFLOW = 'label_prs_trigger.yml';
export const LABEL_WORKFLOW = 'label_prs.yml';

function sameRepo(a, b) {
  return Boolean(a && b && a.toLowerCase() === b.toLowerCase());
}

function headKey(repoFullName, branch, sha) {
  return `${repoFullName.toLowerCase()}\0${branch}\0${sha}`;
}

export function isActionRequiredRun(run) {
  return run?.status === 'action_required' || run?.conclusion === 'action_required';
}

// True when the newest pull_request run of label_prs_trigger.yml for `pr`'s
// current head is still awaiting maintainer approval.
export function isLatestTriggerActionRequired(runs, pr) {
  const headRepo = pr.head?.repo?.full_name;
  if (!headRepo) {
    return false;
  }
  const latest = runs
    .filter(
      (run) =>
        run.event === 'pull_request' &&
        run.head_sha === pr.head.sha &&
        run.head_branch === pr.head.ref &&
        sameRepo(run.head_repository?.full_name, headRepo),
    )
    .sort((a, b) => b.id - a.id)[0];
  return isActionRequiredRun(latest);
}

async function labelType(github, core, repo, pr) {
  if (pr.user?.login === 'dependabot[bot]') {
    core.info(`#${pr.number}: dependabot pull requests already carry their type label`);
    return;
  }
  const { data: current } = await github.rest.issues.listLabelsOnIssue({
    ...repo,
    issue_number: pr.number,
    per_page: 100,
  });
  const labels = typeLabelsToAdd(
    pr.title,
    current.map((label) => label.name),
  );
  if (labels.length === 0) {
    core.info(`#${pr.number}: no type label to add`);
    return;
  }
  await github.rest.issues.addLabels({ ...repo, issue_number: pr.number, labels });
  core.info(`#${pr.number}: added ${labels.join(', ')}`);
}

async function findWorkflowRunPr(github, core, repo, workflowRun) {
  const head = workflowRun?.head_repository;
  if (!head) {
    core.info('The head repository no longer exists');
    return null;
  }
  const pulls = await github.paginate(github.rest.pulls.list, {
    ...repo,
    state: 'open',
    head: `${head.owner.login}:${workflowRun.head_branch}`,
    per_page: 100,
  });
  const pr = pulls.find(
    (item) =>
      item.head.sha === workflowRun.head_sha &&
      sameRepo(item.head.repo?.full_name, head.full_name),
  );
  if (!pr) {
    core.info(`No open pull request has head ${head.full_name}@${workflowRun.head_sha}`);
    return null;
  }
  return pr;
}

async function previousSuccessfulSweepAt(github, repo, currentRunId) {
  const { data } = await github.rest.actions.listWorkflowRuns({
    ...repo,
    workflow_id: LABEL_WORKFLOW,
    event: 'schedule',
    status: 'success',
    per_page: 5,
  });
  const previous = (data.workflow_runs || []).find((item) => item.id !== currentRunId);
  return previous?.created_at;
}

async function findPendingPrs(github, core, repo, context, errors) {
  // Incremental scheduled sweeps inspect only action_required trigger runs created
  // since the last successful scheduled run so maintainer label edits on older PRs
  // stay untouched and quiet intervals cost two API calls. On the first scheduled
  // run or a manual dispatch, fall back to unlabeled open fork PRs.
  const since =
    context.eventName === 'schedule'
      ? await previousSuccessfulSweepAt(github, repo, context.runId)
      : undefined;

  let candidates;
  if (since) {
    const runs = await github.paginate(github.rest.actions.listWorkflowRuns, {
      ...repo,
      workflow_id: TRIGGER_WORKFLOW,
      event: 'pull_request',
      status: 'action_required',
      created: `>=${since}`,
      per_page: 100,
    });
    const keys = new Set();
    for (const item of runs) {
      if (item.head_repository?.full_name && item.head_branch && item.head_sha) {
        keys.add(headKey(item.head_repository.full_name, item.head_branch, item.head_sha));
      }
    }
    if (keys.size === 0) {
      core.info(`No action_required trigger runs since ${since}`);
      return [];
    }
    const pulls = await github.paginate(github.rest.pulls.list, {
      ...repo,
      state: 'open',
      per_page: 100,
    });
    candidates = pulls.filter((pr) => {
      const headRepo = pr.head?.repo?.full_name;
      return headRepo && keys.has(headKey(headRepo, pr.head.ref, pr.head.sha));
    });
  } else {
    const pulls = await github.paginate(github.rest.pulls.list, {
      ...repo,
      state: 'open',
      per_page: 100,
    });
    const upstream = `${repo.owner}/${repo.repo}`;
    candidates = pulls.filter(
      (pr) =>
        (!pr.labels || pr.labels.length === 0) &&
        pr.head?.repo?.full_name &&
        !sameRepo(pr.head.repo.full_name, upstream),
    );
  }

  const matched = [];
  for (const pr of candidates) {
    try {
      const { data } = await github.rest.actions.listWorkflowRuns({
        ...repo,
        workflow_id: TRIGGER_WORKFLOW,
        event: 'pull_request',
        head_sha: pr.head.sha,
        per_page: 100,
      });
      if (isLatestTriggerActionRequired(data.workflow_runs || [], pr)) {
        matched.push(pr);
      }
    } catch (error) {
      errors.push(`#${pr.number}: ${error.message}`);
    }
  }
  return matched;
}

export async function run({ github, context, core }) {
  const repo = { owner: context.repo.owner, repo: context.repo.repo };

  if (context.eventName === 'workflow_run') {
    const pr = await findWorkflowRunPr(github, core, repo, context.payload.workflow_run);
    if (!pr) {
      return;
    }
    await labelType(github, core, repo, pr);
    core.setOutput('numbers', String(pr.number));
    return;
  }

  const errors = [];
  const prs = await findPendingPrs(github, core, repo, context, errors);
  const numbers = [];
  for (const pr of prs) {
    try {
      await labelType(github, core, repo, pr);
      numbers.push(String(pr.number));
    } catch (error) {
      errors.push(`#${pr.number}: ${error.message}`);
    }
  }
  if (numbers.length > 0) {
    core.setOutput('numbers', numbers.join('\n'));
  }
  if (errors.length > 0) {
    core.setFailed(errors.join('\n'));
  }
}
