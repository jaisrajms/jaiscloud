#!/usr/bin/env bash
# Build the test-only mock JVM instrumentation agent as a self-contained jar.
#
# Requires a JDK (javac/jar) and ASM jars. ASM is resolved from ASM_JAR /
# ASM_TREE_JAR, or from a local Maven repository (~/.m2/repository). If ASM is
# absent, pass ASM_JAR=... ASM_TREE_JAR=... or fetch org.ow2.asm:asm and
# org.ow2.asm:asm-tree into ~/.m2. This fixture makes no network calls.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
src="$here/src"
outdir="${VT_AGENT_BUILD_DIR:-$here/build}"
classes="$outdir/classes"
staging="$outdir/staging"

find_m2_jar() {
  local artifact="$1"
  local dir="$HOME/.m2/repository/org/ow2/asm/$artifact"
  if [[ -d "$dir" ]]; then
    ls -1 "$dir"/*/"$artifact"-*.jar 2>/dev/null | sort -V | tail -n 1
  fi
}

ASM_JAR="${ASM_JAR:-$(find_m2_jar asm || true)}"
ASM_TREE_JAR="${ASM_TREE_JAR:-$(find_m2_jar asm-tree || true)}"
if [[ -z "${ASM_JAR:-}" || ! -f "$ASM_JAR" || -z "${ASM_TREE_JAR:-}" || ! -f "$ASM_TREE_JAR" ]]; then
  echo "error: ASM jars not found." >&2
  echo "  Set ASM_JAR and ASM_TREE_JAR, or place org.ow2.asm:asm and org.ow2.asm:asm-tree jars in ~/.m2/repository." >&2
  echo "  Example coordinates: org.ow2.asm:asm:9.10.1 and org.ow2.asm:asm-tree:9.10.1" >&2
  exit 2
fi
if ! command -v javac >/dev/null 2>&1; then
  echo "error: javac not found on PATH; install a JDK to build the mock agent." >&2
  exit 2
fi

rm -rf "$outdir"
mkdir -p "$classes" "$staging"

# Compile agent sources (Java 8 compatible; override with JAVA_RELEASE=11/17).
mapfile -t sources < <(find "$src" -name '*.java' | sort)
javac --release "${JAVA_RELEASE:-8}" -Xlint:-options -cp "$ASM_JAR:$ASM_TREE_JAR" -d "$classes" "${sources[@]}"

cp -R "$classes"/. "$staging"/
(cd "$staging" && jar xf "$ASM_JAR" && jar xf "$ASM_TREE_JAR")
find "$staging" -name 'module-info.class' -delete
rm -f "$staging/META-INF/MANIFEST.MF"

manifest="$outdir/MANIFEST.MF"
cat > "$manifest" <<'EOF'
Manifest-Version: 1.0
Premain-Class: io.jaiscloud.vt.agent.VirtualTimeAgent
Agent-Class: io.jaiscloud.vt.agent.VirtualTimeAgent
Can-Retransform-Classes: true
Can-Redefine-Classes: true
EOF

jar cfm "$outdir/vt-agent.jar" "$manifest" -C "$staging" .
echo "Built $outdir/vt-agent.jar (ASM: $ASM_JAR, $ASM_TREE_JAR)"
