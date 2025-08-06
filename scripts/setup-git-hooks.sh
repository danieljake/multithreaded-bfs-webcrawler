#!/usr/bin/env sh
set -eu

git config core.hooksPath .githooks

echo "Git hooks installed. Commits will be validated by .githooks/pre-commit."
