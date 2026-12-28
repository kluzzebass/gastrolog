#!/usr/bin/env bash
#
# The issue operations `gh issue` has no flag for: status, priority, and a
# work queue that knows about blockers.
#
#   scripts/issue.sh ready [Bug|Feature|Task]     unblocked open issues, most urgent first
#   scripts/issue.sh status <number> "<status>"   Draft | Backlog | Todo | In progress | In review
#   scripts/issue.sh priority <number> <level>    Urgent | High | Medium | Low
#   scripts/issue.sh find <old-id>                GitHub number and title of a pre-migration ID
#
# Closing is deliberately absent: it needs the user's approval and goes
# through `gh issue close`.
set -euo pipefail

usage() { sed -n '3,12p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2; }
query() { gh api graphql -F owner='{owner}' -F name='{repo}' "$@"; }

option_ids() {
  query -F number="$1" -f query='
    query($owner: String!, $name: String!, $number: Int!) {
      repository(owner: $owner, name: $name) {
        issue(number: $number) { id }
        planningStatuses(first: 20) { nodes { id name } }
        issueFields(first: 20) {
          nodes { ... on IssueFieldSingleSelect { id name options { id name } } }
        }
      }
    }' --jq .data.repository
}

case "${1:-}" in
  ready)
    query --paginate -f query='
      query($owner: String!, $name: String!, $endCursor: String) {
        repository(owner: $owner, name: $name) {
          issues(first: 100, after: $endCursor, states: OPEN) {
            pageInfo { hasNextPage endCursor }
            nodes {
              number title
              status { name }
              issueType { name }
              labels(first: 50) { nodes { name } }
              blockedBy(first: 50) { nodes { state } }
              issueFieldValues(first: 10) {
                nodes { ... on IssueFieldSingleSelectValue { name } }
              }
            }
          }
        }
      }' --jq '.data.repository.issues.nodes[]' |
      jq -rs --arg type "${2:-}" '
        def rank: {"Urgent": 0, "High": 1, "Medium": 2, "Low": 3}[.] // 4;
        map({number, title,
             status: .status.name,
             type: (.issueType.name // "-"),
             labels: [.labels.nodes[].name],
             blocked: any(.blockedBy.nodes[]; .state == "OPEN"),
             priority: ([.issueFieldValues.nodes[].name // empty] | first // "-")})
        | map(select((.blocked | not)
                     and (.status | IN("Backlog", "Todo"))
                     and (.labels | any(. == "blocked" or . == "deferred") | not)
                     and ($type == "" or .type == $type)))
        | sort_by((.type != "Bug"), (.priority | rank),
                  (.labels | any(. == "priority: minimal")), .number)
        | .[] | "#\(.number)\t\(.priority)\t\(.type)\t\(.title)"'
    ;;
  status)
    [ $# -eq 3 ] || usage
    case "$3" in
      Draft | Backlog | Todo | "In progress" | "In review") ;;
      *) echo "not a working status: $3" >&2; usage ;;
    esac
    ids=$(option_ids "$2")
    gh api graphql \
      -f issue="$(jq -r .issue.id <<<"$ids")" \
      -f status="$(jq -er --arg s "$3" '.planningStatuses.nodes[] | select(.name == $s).id' <<<"$ids")" \
      -f query='mutation($issue: ID!, $status: ID!) {
        setIssueStatus(input: {issueId: $issue, statusId: $status}) { clientMutationId }
      }' >/dev/null
    echo "#$2: $3"
    ;;
  priority)
    [ $# -eq 3 ] || usage
    ids=$(option_ids "$2")
    field=$(jq -e '.issueFields.nodes[] | select(.name == "Priority")' <<<"$ids")
    option=$(jq -er --arg p "$3" '.options[] | select(.name == $p).id' <<<"$field") ||
      { echo "not a priority: $3" >&2; usage; }
    gh api graphql \
      -f issue="$(jq -r .issue.id <<<"$ids")" \
      -f field="$(jq -r .id <<<"$field")" \
      -f option="$option" \
      -f query='mutation($issue: ID!, $field: ID!, $option: ID!) {
        setIssueFieldValue(input: {issueId: $issue, issueFields: [{fieldId: $field, singleSelectOptionId: $option}]}) { clientMutationId }
      }' >/dev/null
    echo "#$2: $3"
    ;;
  find)
    [ $# -eq 2 ] || usage
    grep -E "^([a-z]+-)?${2}	" "$(dirname "$0")/../docs/dcat-issue-map.tsv"
    ;;
  *) usage ;;
esac
