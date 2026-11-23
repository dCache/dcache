#!/bin/sh
#
# Prepare the dCache View end-to-end test: upload a test file as the
# OIDC user kermit, into kermit's home directory, and write the file's
# name to /dv-file.
#
# Usage: run-dcache-view-prepare.sh <local-file>
#
# The token is obtained with oidc-agent (code flow), as in
# run-oidc-code-flow-test.sh.
#

set -e

SRC="$1"
NAME=dv-test-$(date +%s).txt
API=https://store-door-svc:3881/api/v1
WEBDAV=https://store-door-svc:8083

dnf -q install -y epel-release
dnf install -q -y oidc-agent-cli jq

#
# See: https://github.com/indigo-dc/oidc-agent/pull/601
#
mkdir -p ~/.config/oidc-agent
echo '{}' > ~/.config/oidc-agent/issuer.config

eval `oidc-agent --quiet`

#
# Code flow, as in run-oidc-code-flow-test.sh (the password flow is
# rejected by the CI Keycloak with invalid_client): oidc-gen prints a
# login URL, curl plays the browser and logs in as kermit.
#
stdbuf -oL -eL oidc-gen --pub --scope-max \
    --iss http://keycloak:8080/realms/dcache-test \
    --flow=code \
    --client-id=dcache  \
    --redirect-uri=http://localhost:8080 \
    --no-save dcache-test > /tmp/oidc-gen.log 2>&1 &

TIMEOUT=30
ELAPSED=0
while ! grep -q 'https\?://[^ ]*' /tmp/oidc-gen.log 2>/dev/null; do
    sleep 1
    ELAPSED=$((ELAPSED + 1))
    if [ "$ELAPSED" -ge "$TIMEOUT" ]; then
        echo "Timed out waiting for oidc-gen to print an authorization URL:"
        cat /tmp/oidc-gen.log
        exit 1
    fi
done
AUTH_URL=$(grep -o 'https\?://[^ ]*' /tmp/oidc-gen.log | tail -1)

COOKIES=$(mktemp)
LOGIN_PAGE=$(curl -s -k -c "$COOKIES" "$AUTH_URL")
FORM_ACTION=$(echo "$LOGIN_PAGE" | grep -o 'action="[^"]*"' | head -1 | sed -e 's/action="//' -e 's/"$//' -e 's/&amp;/\&/g')

curl -s -k -b "$COOKIES" -c "$COOKIES" -L -o /dev/null \
    --data-urlencode "username=kermit" \
    --data-urlencode "password=let-me-in" \
    "$FORM_ACTION"

wait || true

TOKEN=$(oidc-token dcache-test)
if [ -z "${TOKEN}" ]; then
    echo "No token from oidc-agent for kermit"
    exit 1
fi

HOME_DIR=$(curl --fail -s -k -H "Authorization: Bearer ${TOKEN}" "${API}/user" | jq -r '.homeDirectory // "/"')
HOME_DIR=${HOME_DIR%/}
echo "kermit's home directory: ${HOME_DIR:-/}"

STATUS=$(curl -s -k -o /dev/null -w "%{http_code}" \
    -H "Authorization: Bearer ${TOKEN}" \
    -T "${SRC}" "${WEBDAV}${HOME_DIR}/${NAME}")
echo "PUT ${HOME_DIR}/${NAME}: ${STATUS}"
if [ "${STATUS}" != "201" ]; then
    echo "Could not upload a test file into kermit's home directory"
    exit 1
fi

echo "${NAME}" > /dv-file
echo "Test file (relative to home): ${NAME}"
