#!/usr/bin/env bash
# Post a "new update" embed to Discord after a merge to main.
#
# The text comes from the merged PR's description, section "## 📣 Для Discord"
# (see .github/pull_request_template.md): an optional **bold first line** becomes
# the embed title, the rest its body. No section -> a short generic text.
# A PR with the label "no-notify" sends nothing.
#
# Env: WEBHOOK, GH_TOKEN, REPO (owner/name), SHA, SERVER_URL.
# Local test: WEBHOOK=dry-run PR_JSON=pr.json .github/scripts/discord-notify.sh
set -euo pipefail

if [ -z "${WEBHOOK:-}" ]; then
  echo "DISCORD_WEBHOOK is not set; skipping."
  exit 0
fi

SERVER_URL=${SERVER_URL:-https://github.com}
if [ -n "${PR_JSON:-}" ]; then
  pr=$(cat "$PR_JSON")
else
  pr=$(gh api "repos/$REPO/commits/$SHA/pulls" --jq '[.[] | select(.merged_at != null)][0] // {}')
fi

if jq -e '(.labels // []) | map(.name) | index("no-notify")' <<<"$pr" >/dev/null; then
  echo "PR has the no-notify label; skipping."
  exit 0
fi

pr_number=$(jq -r '.number // empty' <<<"$pr")
pr_url=$(jq -r '.html_url // empty' <<<"$pr")
body=$(jq -r '.body // ""' <<<"$pr" | tr -d '\r')

# Lines after the "Для Discord" heading, up to the next "## " heading; HTML comments
# and the "Generated with Claude Code" footer dropped.
section=$(printf '%s\n' "$body" | awk '
  /^##[[:space:]].*Для Discord/ { on=1; next }
  on && /^##[[:space:]]/ { exit }
  on { print }
' | perl -0pe 's/<!--.*?-->//gs; s/^.*Generated with.*Claude Code.*\n?//mg; s/\A\s+//; s/\s+\z//')

title="Вышло обновление"
if [ -n "$section" ]; then
  first=$(printf '%s\n' "$section" | head -n1)
  if [[ "$first" =~ ^\*\*(.+)\*\*[[:space:]]*$ ]]; then
    title=${BASH_REMATCH[1]}
    section=$(printf '%s\n' "$section" | tail -n +2 | perl -0pe 's/\A\s+//')
  fi
fi
# The untouched template placeholder means the author didn't write anything.
if [ "$title" = "Короткий заголовок обновления" ]; then
  title="Вышло обновление"; section=""
fi
if [ -z "$section" ]; then
  section="Небольшие исправления и улучшения. Обнови, чтобы всё работало стабильнее."
fi

logo="https://raw.githubusercontent.com/$REPO/main/docs/logo.png"
short_sha=${SHA:0:7}
commit_url="$SERVER_URL/$REPO/commit/$SHA"
link_url=${pr_url:-$commit_url}
if [ -n "$pr_number" ]; then link_text="PR #$pr_number"; else link_text="Коммит $short_sha"; fi

payload=$(jq -n \
  --arg title "$title" --arg desc "$section" --arg logo "$logo" \
  --arg url "$link_url" --arg link_text "$link_text" \
  --arg sha "$short_sha" --arg commit_url "$commit_url" \
  --arg ts "$(date -u +%Y-%m-%dT%H:%M:%SZ)" '{
  username: "Chorus",
  avatar_url: $logo,
  allowed_mentions: {parse: []},
  embeds: [{
    author: {name: "Chorus · обновление", icon_url: $logo},
    title: ("🚀 " + $title)[0:256],
    url: $url,
    description: $desc[0:3500],
    color: 8150271,
    thumbnail: {url: $logo},
    fields: [
      {name: "🔄 Как обновиться",
       value: "**Docker:** запусти `docker-update.sh` (на Windows — `docker-update.bat`)\n**Без Docker:** `git pull`, потом перезапусти `dashboard.py`"},
      {name: "📦 Версия", value: ("[`" + $sha + "`](" + $commit_url + ")"), inline: true},
      {name: "🔗 Подробнее", value: ("[" + $link_text + "](" + $url + ")"), inline: true}
    ],
    footer: {text: "Chorus • автоматическое уведомление", icon_url: $logo},
    timestamp: $ts
  }]
}')

if [ "$WEBHOOK" = "dry-run" ]; then
  printf '%s\n' "$payload"
  exit 0
fi
curl -sSf -H 'Content-Type: application/json' -d "$payload" "$WEBHOOK"
echo "Sent update notice to Discord."
