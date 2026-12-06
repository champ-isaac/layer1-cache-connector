#!/usr/bin/env bash
# Check the docs: README.md and docs/*.md.
#   1. Every relative link points to a file that exists, and every #anchor matches
#      a heading in its target (GitHub-style slugs). Fenced code and inline code
#      are ignored. External links (http:, mailto:, ...) are not fetched.
#   2. Every ```mermaid block parses with the real Mermaid library.
# Run it from anywhere: it moves to the repo root. It prints "FAIL file:line: reason"
# for each problem and exits 1 if there is any, 0 if there is none. It edits nothing
# in the repo.
#
# Check 2 needs node and npm on PATH and network access. It installs pinned
# mermaid and jsdom into a temporary directory and deletes that directory on exit,
# so no package.json or node_modules enters the repo.
set -u
MERMAID_VERSION=12.4.1
JSDOM_VERSION=31.0.1

cd "$(dirname "$0")/.." || exit 1
shopt -s nullglob
FILES=(README.md docs/*.md)
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
rc=0

echo "== links and anchors in: ${FILES[*]}"
perl - "${FILES[@]}" <<'PERL' || rc=1
use strict; use warnings; use utf8;
binmode STDOUT, ':encoding(UTF-8)';
my @files = @ARGV;

sub slug {
    my $h = shift;
    $h =~ s/`([^`]*)`/$1/g;               # inline code keeps its text
    $h =~ s/\[([^\]]*)\]\([^)]*\)/$1/g;   # a link keeps its text
    $h = lc $h;
    $h =~ s/^\s+|\s+$//g;
    $h =~ s/[^\p{L}\p{N}_\- ]//g;         # drop punctuation
    $h =~ tr/ /-/;
    return $h;
}

# [line number, text] for every line outside a code fence
sub lines {
    my $f = shift;
    open my $fh, '<:encoding(UTF-8)', $f or die "$f: $!\n";
    my ($in, $n, @out) = (0, 0);
    while (my $l = <$fh>) {
        $n++; chomp $l;
        if ($l =~ /^\s*(?:```|~~~)/) { $in = !$in; next }
        push @out, [$n, $l] unless $in;
    }
    return @out;
}

my %anchor;
sub anchors {
    my $f = shift;
    return $anchor{$f} //= do {
        my (%seen, %set);
        for (lines($f)) {
            if ($_->[1] =~ /^#{1,6}\s+(.*?)\s*#*\s*$/) {
                my $s = slug($1);
                my $k = $seen{$s}++;           # GitHub numbers repeated headings -1, -2, ...
                $set{$k ? "$s-$k" : $s} = 1;
            }
        }
        \%set;
    };
}

sub normpath {
    my @out;
    for my $p (split m{/}, shift) {
        next if $p eq '' || $p eq '.';
        if ($p eq '..') { pop @out } else { push @out, $p }
    }
    return join '/', @out;
}

my ($total, $external, $bad) = (0, 0, 0);
for my $f (@files) {
    (my $dir = $f) =~ s{[^/]*$}{};
    for (lines($f)) {
        my ($n, $l) = @$_;
        (my $c = $l) =~ s/`[^`]*`//g;           # inline code is not a link
        my @t;
        while ($c =~ /(?<!!)\[[^\]]*\]\(([^)\s]+)(?:\s+"[^"]*")?\)|!\[[^\]]*\]\(([^)\s]+)\)/g) { push @t, $1 // $2 }
        push @t, $1 if $c =~ /^\s*\[[^\]]+\]:\s*(\S+)/;
        while ($c =~ /(?:href|src)="([^"]+)"/g) { push @t, $1 }
        for my $t (@t) {
            $total++;
            if ($t =~ /^[a-z][a-z0-9+.-]*:/i) { $external++; next }
            my ($p, $frag) = split /#/, $t, 2;
            $frag //= '';
            my $tgt = $p eq '' ? $f : normpath($dir . $p);
            my $why;
            if (!-e $tgt) { $why = "$tgt does not exist" }
            elsif ($frag ne '') {
                if ($tgt !~ /\.md$/ || !-f $tgt) { $why = "$tgt is not a markdown file, so #$frag cannot be checked" }
                elsif (!anchors($tgt)->{lc $frag}) { $why = "no heading in $tgt has the slug #$frag" }
            }
            if (defined $why) { $bad++; print "FAIL $f:$n: link ($t): $why\n" }
        }
    }
}
print "links: $total found, $external external (not fetched), $bad broken\n";
exit($bad ? 1 : 0);
PERL

echo "== mermaid blocks in: ${FILES[*]}"
if ! command -v node >/dev/null || ! command -v npm >/dev/null; then
  echo "FAIL: check 2 needs node and npm on PATH to parse mermaid blocks"
  rc=1
else
  cat > "$WORK/parse.mjs" <<'JS'
import { JSDOM } from "jsdom";
import fs from "node:fs";
const [root, ...files] = process.argv.slice(2);
const dom = new JSDOM("<!DOCTYPE html><body></body>");
globalThis.window = dom.window;
globalThis.document = dom.window.document;
Object.defineProperty(globalThis, "navigator", { value: dom.window.navigator, configurable: true });
const mermaid = (await import("mermaid")).default;
mermaid.initialize({ startOnLoad: false });
process.chdir(root);
let blocks = 0, bad = 0;
for (const f of files) {
  const lines = fs.readFileSync(f, "utf8").split("\n");
  for (let i = 0; i < lines.length; i++) {
    if (!/^\s*```mermaid\s*$/.test(lines[i])) continue;
    const start = i + 1;
    const body = [];
    for (i++; i < lines.length && !/^\s*```\s*$/.test(lines[i]); i++) body.push(lines[i]);
    blocks++;
    if (i >= lines.length) { bad++; console.log(`FAIL ${f}:${start}: mermaid block is never closed`); continue; }
    try {
      await mermaid.parse(body.join("\n") + "\n");
    } catch (e) {
      bad++;
      const msg = String(e.message || e).split("\n").slice(0, 3).join(" | ");
      console.log(`FAIL ${f}:${start}: mermaid block does not parse: ${msg}`);
    }
  }
}
console.log(`mermaid: ${blocks} blocks, ${bad} failed`);
process.exit(bad ? 1 : 0);
JS
  if ! (cd "$WORK" && npm init -y >/dev/null 2>&1 \
        && npm install --silent --no-audit --no-fund --no-package-lock \
             "mermaid@$MERMAID_VERSION" "jsdom@$JSDOM_VERSION" >"$WORK/npm.log" 2>&1); then
    echo "FAIL: could not install mermaid@$MERMAID_VERSION and jsdom@$JSDOM_VERSION (network?):"
    tail -5 "$WORK/npm.log" 2>/dev/null
    rc=1
  else
    node "$WORK/parse.mjs" "$PWD" "${FILES[@]}" || rc=1
  fi
fi

if [ "$rc" -eq 0 ]; then echo "docs ok"; else echo "docs check FAILED"; fi
exit "$rc"
