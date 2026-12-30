#!/usr/bin/env bash
# Checks the signed Maven repository the Release workflow hands out (release.yml, the sign job):
#
#   check-signed-repository.sh <repository> <version>
#
# <repository> is the folder `publishToMavenLocal` wrote. Every module under org/streamrune holds
# <version> and no other, with its POM, Gradle metadata, jar, sources jar and Javadoc jar, and every
# file has a good signature beside it, all of them by one key. The key is read from the environment
# variable SIGNING_KEY, the export the build signs with, into a keyring that is deleted at the end.
# The number of modules is reported and not assumed. The last line of the output is the fingerprint
# of the key that signed.
#
# The Central Portal makes these checks for an upload; for a repository of plain files nothing else
# does.
set -euo pipefail

[ $# -eq 2 ] || { echo "::error::Usage: check-signed-repository.sh <repository> <version>"; exit 2; }
version=$2
repo="$1/org/streamrune"
problems=0
problem() { echo "::error::$*"; problems=$((problems + 1)); }

[ -d "$repo" ] || { echo "::error::No module was published: $repo does not exist."; exit 1; }
[ -n "${SIGNING_KEY:-}" ] || { echo "::error::SIGNING_KEY is not set: the signatures cannot be checked."; exit 1; }

GNUPGHOME=$(mktemp -d)
export GNUPGHOME
trap 'gpgconf --kill all > /dev/null 2>&1 || true; rm -rf "$GNUPGHOME"' EXIT
printf '%s\n' "$SIGNING_KEY" | gpg --batch --quiet --import > /dev/null 2>&1 \
  || { echo "::error::gpg cannot read SIGNING_KEY."; exit 1; }

modules=0
files=0
signers=""
for module in "$repo"/*/; do
  [ -d "$module" ] || continue
  name=$(basename "$module")
  modules=$((modules + 1))
  for dir in "$module"*/; do
    [ -d "$dir" ] || continue
    [ "$(basename "$dir")" = "$version" ] || problem "$name holds the version $(basename "$dir"), not only $version."
  done
  for suffix in .pom .module .jar -sources.jar -javadoc.jar; do
    [ -s "$module$version/$name-$version$suffix" ] || problem "$name has no $name-$version$suffix."
  done
  # Every file, checksums, signatures and repository metadata aside.
  while IFS= read -r file; do
    files=$((files + 1))
    if [ ! -f "$file.asc" ]; then
      problem "${file#"$repo"/} has no signature."
      continue
    fi
    # GOODSIG excludes a signature by an expired or revoked key; VALIDSIG names the fingerprint.
    status=$(gpg --batch --status-fd 1 --verify "$file.asc" "$file" 2> /dev/null || true)
    signer=$(awk '$2 == "GOODSIG" { good = 1 } $2 == "VALIDSIG" { key = $3 } END { if (good) print key }' <<< "$status")
    if [ -z "$signer" ]; then
      problem "The signature of ${file#"$repo"/} is not a good one by the key in SIGNING_KEY."
    elif [[ " $signers " != *" $signer "* ]]; then
      signers="$signers $signer"
    fi
  done < <(find "$module" -type f ! -name '*.asc' ! -name '*.md5' ! -name '*.sha1' \
             ! -name '*.sha256' ! -name '*.sha512' ! -name 'maven-metadata*' | sort)
done

[ "$modules" -ge 1 ] && [ "$files" -ge 1 ] || problem "No module was published."
read -ra keys <<< "$signers"
[ "${#keys[@]}" -le 1 ] || problem "More than one key signed: ${keys[*]}."
echo "$modules modules, $files files, $problems problems."
[ "$problems" -eq 0 ] || exit 1
echo "${keys[0]}"
