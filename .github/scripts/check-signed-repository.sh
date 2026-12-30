#!/usr/bin/env bash
# Checks the signed Maven repository the Release workflow hands out (release.yml, the sign job), on
# the runner and again wherever its artifact is unpacked:
#
#   check-signed-repository.sh <repository> <version> [<module>...]
#
# <repository> is the folder `publishToMavenLocal` wrote. It holds the named modules and nothing
# else; without names, the modules that the checkout of this script publishes, so run the script of
# the release tag. Every module under org/streamrune holds <version> and no other, with its POM,
# Gradle metadata, jar, sources jar and Javadoc jar. The POM and the Gradle metadata name the module
# at <version> and no snapshot, and each jar is a whole archive. Every file has a good signature
# beside it, all of them by one key, the one SIGNING_KEY_ID names when it is set.
#
# The key is read from the environment variable SIGNING_KEY, ASCII-armored, into a keyring that is
# deleted at the end. The public key serves as well as the secret one the build signs with. The last
# line of the output is the fingerprint of the key that signed.
#
# The Central Portal makes these checks for an upload; for a repository of plain files nothing else
# does.
set -euo pipefail

usage="Usage: check-signed-repository.sh <repository> <version> [<module>...]"
[ $# -ge 2 ] || { echo "::error::$usage"; exit 2; }
[ -d "$1" ] || { echo "::error::No module was published: $1 does not exist."; exit 1; }
root=$(cd "$1" && pwd -P) # find does not descend into a symbolic link it is given
version=$2
shift 2
if [ $# -gt 0 ]; then
  expected=" $* "
else
  # Each published module records its API in api/<module>.api (the task verifyApiSurface). The
  # starter is published without a class, so without that file.
  checkout=$(cd "$(dirname "$0")/../.." && pwd -P)
  recorded=$(git -C "$checkout" ls-files '*/api/*.api' | sed 's|.*/||; s|\.api$||')
  [ -n "$recorded" ] || { echo "::error::No published module is recorded in $checkout."; exit 1; }
  expected=" $(tr '\n' ' ' <<< "$recorded")streamrune-spring-boot-starter "
fi
repo="$root/org/streamrune"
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
  [[ "$expected" == *" $name "* ]] || problem "$name is not a module of this release."
  for dir in "$module"*/; do
    [ -d "$dir" ] || continue
    [ "$(basename "$dir")" = "$version" ] || problem "$name holds the version $(basename "$dir"), not only $version."
  done
  for suffix in .pom .module .jar -sources.jar -javadoc.jar; do
    [ -s "$module$version/$name-$version$suffix" ] || problem "$name has no $name-$version$suffix."
  done
  # The first group, name and version in either file are those of the module itself.
  base="$module$version/$name-$version"
  want="org.streamrune:$name:$version"
  if [ -s "$base.pom" ]; then
    got=$(sed -nE 's/^ *<(groupId|artifactId|version)>(.*)<.*/\2/p' "$base.pom" | sed -n 1,3p | paste -sd: -)
    [ "$got" = "$want" ] || problem "The POM of $name names $got, not $want."
  fi
  if [ -s "$base.module" ]; then
    got=$(sed -nE 's/^ *"(group|module|version)": "(.*)".*/\2/p' "$base.module" | sed -n 1,3p | paste -sd: -)
    [ "$got" = "$want" ] || problem "The Gradle metadata of $name names $got, not $want."
  fi
  for file in "$base.pom" "$base.module"; do
    if [ -f "$file" ] && grep -q -- '-SNAPSHOT' "$file"; then problem "${file#"$repo"/} names a snapshot."; fi
  done
  for file in "$base"*.jar; do
    [ ! -s "$file" ] || unzip -tqq "$file" > /dev/null 2>&1 || problem "${file#"$repo"/} is not a whole archive."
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

for name in $expected; do
  [ -d "$repo/$name" ] || problem "The module $name is missing."
done
# Nothing beside the modules: this script reads nothing else, and the artifact would carry it.
while IFS= read -r file; do
  problem "${file#"$root"/} belongs to no module at $version."
done < <(find "$root" -type f ! -path "$repo/*/$version/*" ! -name 'maven-metadata*' | sort)

[ "$modules" -ge 1 ] && [ "$files" -ge 1 ] || problem "No module was published."
read -ra keys <<< "$signers"
[ "${#keys[@]}" -le 1 ] || problem "More than one key signed: ${keys[*]}."
id=$(tr 'a-f' 'A-F' <<< "${SIGNING_KEY_ID:-}")
if [ -n "$id" ] && [ "${#keys[@]}" -eq 1 ] && [[ "${keys[0]}" != *"$id" ]]; then
  problem "The key ${keys[0]} signed, not the one SIGNING_KEY_ID names ($id)."
fi
echo "$modules modules, $files files, $problems problems."
[ "$problems" -eq 0 ] || exit 1
echo "${keys[0]}"
