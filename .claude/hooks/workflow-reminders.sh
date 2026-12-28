#!/bin/sh
# PreToolUse hook for Bash: context-aware workflow reminders.
#
# Gate strategy: gh issue close, git merge and git push stay off the allow-list,
# so they require the permission prompt (the real gate).
# This hook adds advisory reminders for workflow discipline.
# Rules sourced from AGENTS.md.

command=$(jq -r '.tool_input.command // ""' 2>/dev/null)

# Only match commands that START with the dangerous verb (not substrings
# inside echo/grep/test commands).
case "$command" in
  "gh issue close"*)
    echo '{"systemMessage":"STOP: closing an issue requires explicit user approval. Workflow: (1) set status to In review, (2) ask the user to test, (3) wait for user to say close, (4) only then run gh issue close."}'
    ;;
  "gh issue view"*|"scripts/issue.sh status "*"In progress"*)
    echo '{"systemMessage":"REMINDER: Always create a new branch with the issue number in the name BEFORE starting work (git checkout -b fix/1234-topic). Do NOT work directly on main."}'
    ;;
esac
