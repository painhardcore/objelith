#!/bin/sh
set -eu
site=$1 version=$2 dist=$3

rm -rf "${site:?}/$version"
cp -R "$dist" "$site/$version"
# GitHub Pages runs Jekyll otherwise, which drops Astro's _astro/ directory.
touch "$site/.nojekyll"

# sort -V puts v1.2.0-rc.1 after v1.2.0, but v1.2.0~rc.1 before it.
releases=$(find "$site" -mindepth 1 -maxdepth 1 -type d -name 'v*' -exec basename {} \; | sed 's/-/~/' | sort -rV | sed 's/~/-/')
latest=$(printf '%s\n' "$releases" | grep -v -- - | head -n 1)
latest=${latest:-next}

printf '%s\n' "$releases" | jq -R -s --arg latest "$latest" '{latest: $latest, versions: split("\n") | map(select(. != ""))}' > "$site/versions.json"

cat > "$site/index.html" <<EOF
<!doctype html>
<meta charset="utf-8">
<title>objelith documentation</title>
<meta http-equiv="refresh" content="0; url=$latest/">
<link rel="canonical" href="$latest/">
<a href="$latest/">objelith documentation</a>
EOF

cat > "$site/404.html" <<EOF
<!doctype html>
<meta charset="utf-8">
<title>Page not found</title>
<script>
  var known = $(find "$site" -mindepth 1 -maxdepth 1 -type d ! -name '.*' -exec basename {} \; | jq -R -s -c 'split("\n") | map(select(. != ""))');
  var m = location.pathname.match(/^(\/[^/]+\/)([^/]+)\//) || [null, '/' + location.pathname.split('/')[1] + '/'];
  location.replace(m[1] + (known.indexOf(m[2]) >= 0 ? m[2] : '$latest') + '/');
</script>
<p>This page does not exist.</p>
EOF
