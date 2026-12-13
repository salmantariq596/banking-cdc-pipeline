#!/bin/sh
# Keeps the Slack webhook out of the config file and out of the process list.
set -eu
umask 077
if [ -n "${REC_SLACK_WEBHOOK_URL:-}" ]; then
    printf '%s' "$REC_SLACK_WEBHOOK_URL" > /tmp/slack_webhook_url
    config=/etc/alertmanager/alertmanager.yml
else
    echo "REC_SLACK_WEBHOOK_URL is not set: alerts are kept in Alertmanager and not sent" >&2
    config=/etc/alertmanager/no-receiver.yml
fi
unset REC_SLACK_WEBHOOK_URL
exec /bin/alertmanager --config.file="$config" --storage.path=/alertmanager
