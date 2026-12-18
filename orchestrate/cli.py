"""ChRIS entry point. Kept tiny so everything else is importable without chris_plugin."""

import sys
from argparse import Namespace
from pathlib import Path

from chris_plugin import chris_plugin

from .app import parser, run_plugin


@chris_plugin(
    parser=parser,
    title="Resilient pipeline orchestrator",
    category="Utility",
    min_memory_limit="200Mi",
    min_cpu_limit="1000m",
    min_gpu_limit=0,
)
def main(options: Namespace, inputdir: Path, outputdir: Path):
    code = run_plugin(options, inputdir, outputdir)
    if code:
        sys.exit(code)  # non-zero makes the node show as failed in ChRIS


if __name__ == "__main__":
    main()
