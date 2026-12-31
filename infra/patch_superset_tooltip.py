"""Add an opt-in absolute-error tooltip row to Superset 6.0's line chart.

The extra value is computed from existing plotted observations, so it never
creates a third series or affects the chart's scale. Fail the image build if
the pinned frontend bundle changes instead of patching an unknown formatter.
"""

import hashlib
from pathlib import Path


MARKER = "/* electricity_absolute_error_tooltip_v2 */"
NEEDLE = "return(0,Tn.L)(m,mt(a),b)}},legend:"
CONFIG_NEEDLE = "const mt=Ve===$e.s.Temporal?Rl(ae):String"
CONFIG_JS = """
const electricityTooltipConfig=c.absoluteErrorTooltip||e.rawFormData?.absoluteErrorTooltip||{
  predictedLabel:"Dự báo (kW)",actualLabel:"Thực tế (kW)",label:"Sai số tuyệt đối (kW)"
};
"""
TOOLTIP_JS = MARKER + """
const absoluteErrorConfig=electricityTooltipConfig;
if(absoluteErrorConfig){
  const predictedPoint=n.find(point=>point.seriesName===absoluteErrorConfig.predictedLabel);
  const actualPoint=n.find(point=>point.seriesName===absoluteErrorConfig.actualLabel);
  const predictedObservation=s[absoluteErrorConfig.predictedLabel]?.observation??predictedPoint?.value?.[r];
  const actualObservation=s[absoluteErrorConfig.actualLabel]?.observation??actualPoint?.value?.[r];
  if(Number.isFinite(predictedObservation)&&Number.isFinite(actualObservation)){
    m.push([absoluteErrorConfig.label||"Absolute error",
      u.format(Math.abs(predictedObservation-actualObservation))]);
  }
}
"""


def patch_assets(directory: Path) -> None:
    manifest = directory / "manifest.json"
    manifest_content = manifest.read_text(encoding="utf-8")
    matches = []
    for path in directory.glob("*.js"):
        content = path.read_text(encoding="utf-8")
        if MARKER in content and path.name in manifest_content:
            print(f"Absolute-error tooltip already installed: {path.name}")
            return
        if NEEDLE in content:
            matches.append((path, content))
    if (len(matches) != 1 or matches[0][1].count(NEEDLE) != 1
            or matches[0][1].count(CONFIG_NEEDLE) != 1):
        raise RuntimeError("Expected exactly one Superset 6.0 line-chart tooltip formatter")
    path, content = matches[0]
    # Capture the configuration outside the formatter: its local `c` is a series
    # map and its `e` is the hover event, not the outer chart form data/props.
    updated = content.replace(CONFIG_NEEDLE, CONFIG_JS + CONFIG_NEEDLE, 1)
    updated = updated.replace(NEEDLE, TOOLTIP_JS + NEEDLE, 1)
    parts = path.name.split(".")
    if len(parts) != 4 or parts[-2:] != ["entry", "js"] or path.name not in manifest_content:
        raise RuntimeError("Unexpected Superset entry bundle or manifest")
    parts[1] = hashlib.sha256(updated.encode("utf-8")).hexdigest()[:20]
    destination = directory / ".".join(parts)
    destination.write_text(updated, encoding="utf-8")
    # A new URL avoids reusing a browser's year-long cache of the old bundle.
    manifest.write_text(manifest_content.replace(path.name, destination.name), encoding="utf-8")
    print(f"Installed absolute-error tooltip with a new asset URL: {destination.name}")


if __name__ == "__main__":
    patch_assets(Path("/app/superset/static/assets"))
