# Goal Alignment And Candidate Task Design

## Contents

- Boundary With task-clarifier
- Goal Alignment Workflow
- Task Fit Assessment
- Candidate Plan Format
- Writing To task-forest
- Anti-Patterns And Fallbacks

## Boundary With task-clarifier

`task-clarifier` decides:

- whether to ask the user;
- whether to ask one question, batch questions, offer method choices, or run an intent interview;
- whether to research, confirm risk, or block before execution.

`task-forest` decides:

- what the current work means inside the global task graph;
- which global goal it serves;
- whether the proposed task can achieve the user's purpose;
- which candidate task plan would serve the purpose more effectively;
- how candidate plans compare on feasibility, effectiveness, accuracy, completeness, stability, robustness, and complexity.

Keep task-clarifier focused on need alignment. Keep task-forest focused on graph structure, candidate task plans, and purpose-to-task fit.

## Goal Alignment Workflow

When the user proposes a new task, changes a task, asks to generate tasks, or the current session purpose is unclear:

1. Read the current graph:

```bash
python3 scripts/task_forest.py list --json
python3 scripts/task_forest.py todo --json
```

2. Apply `$task-clarifier` rules for any decision about asking the user, researching first, offering method choices, confirming risk, or blocking. This file must not define its own clarification route.

3. Convert the working purpose into structured fields:

```text
user_goal: the result the user wants
why_now: why this matters now
success_metrics: how success will be recognized
constraints: hard boundaries
non_goals: explicit exclusions
risk_tolerance: preference across complexity, accuracy, speed, and stability
```

4. Align the purpose with the task forest:

- If it fits an existing global task, use `child_of` or update the existing node.
- If it serves multiple goals, choose one primary parent and connect the rest with `contributes_to`.
- If it does not belong under any existing global task, create a `global_task`.
- If the existing task cannot achieve the purpose, create a better candidate plan.

## Task Fit Assessment

Assess each candidate on the dimensions that affect its fit and execution. Always record fit, the concrete contribution, any uncovered need, confidence, and validation. Add feasibility, effectiveness, accuracy, completeness, stability, robustness, or complexity only when that dimension changes the recommendation.

```text
fit: aligned | partial | weak | misaligned | unknown
fit_confidence: 0.0-1.0
why_not_enough: gaps or risks that affect the result
validation_plan: how to verify the task achieved the purpose
```

Use `feasibility`, `effectiveness`, `accuracy`, `completeness`, `stability`, `robustness`, or `complexity` only when the dimension changes the recommendation.

For `weak`, `misaligned`, or `unknown` fit, record the specific gap and a stronger candidate or risk. Do not mark the task as `ready` while the fit remains unresolved.

## Candidate Plan Format

When the user needs to choose among task plans, offer 2-3 meaningfully different options and describe only the tradeoffs that distinguish them.

```text
I understand your real goal as: ...

Option A: Low-complexity quick version
- Task:
- Coverage:
- Gaps:
- Main tradeoff:
- Validation:

Option B: Balanced version (recommended)
...

Option C: High-completeness version
...

My recommendation: B, because ...
The decision needed from you is: speed first, balanced, or completeness first.
```

Each option must be executable. Avoid filler options.

## Writing To task-forest

After purpose-to-task fit is established, create a proposal and keep each fact in one canonical field:

- `purpose` states why the task exists. A child task describes its local contribution without repeating the parent goal.
- `summary` states current result and scope.
- Add desired outcomes, requirements, acceptance criteria, and success metrics only when they contain distinct execution or verification details.
- Use `alignment` for fit, confidence, material gaps, or validation details that are not already clear from the parent relationship and task criteria.

Avoid repeating the same goal statement in `purpose`, `summary`, `desired_outcomes`, `success_metrics`, and `alignment.user_goal`.

```json
{
  "purpose": "the task's reason and local contribution to its parent goal",
  "requirements": ["distinct execution requirement"],
  "acceptance_criteria": ["observable completion condition"],
  "non_goals": ["explicit exclusions"],
  "assumptions": ["key assumptions"],
  "alignment": {
    "fit": "aligned",
    "fit_confidence": 0.85,
    "why_not_enough": "remaining gaps",
    "validation_plan": ["verification steps"]
  }
}
```

When an alignment record preserves a material decision, keep it to the information that is not already in the task graph:

```json
{
  "action": "record_alignment",
  "alignment": {
    "related_task_ids": ["TF-0001"],
    "selected_option": "B",
    "reason": "the distinguishing reason for the selection",
    "confidence": 0.85
  }
}
```

Add rejected options, candidate summaries, or a validation plan only when they preserve a material decision that cannot be reconstructed from the task graph and proposal. Ordinary `child_of` decomposition does not need a duplicate alignment record.

## Anti-Patterns And Fallbacks

Avoid:

- creating a task while the user's purpose is unclear;
- treating the requested action as the user's real outcome without checking fit;
- generating weak options to reach an option count;
- describing the task without describing how it serves the global purpose;
- ignoring the risk that a task may fail to achieve the purpose.

Fallbacks:

- Unclear purpose: derive the best-supported purpose from the request and existing graph, then record only the necessary assumption.
- Unreliable plans: select a reversible, evidence-backed next step and record the specific uncertainty without waiting for a routine owner verdict.
- Task-purpose conflict: record `record_deviation` or add a `risk` node.
- User wants quick progress: give one recommended plan and add alternatives only when a material decision depends on them.
