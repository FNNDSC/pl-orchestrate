from setuptools import find_packages, setup

setup(
    name="orchestrate",
    version="0.1.0",
    description="A ChRIS plugin that runs, monitors, retries and caches CUBE pipelines per CSV row",
    packages=find_packages(exclude=["tests"]),
    install_requires=["chris_plugin", "requests", "loguru", "tenacity"],
    author="FNNDSC",
    author_email="sandip.samal@childrens.harvard.edu",
    url="https://github.com/FNNDSC/pl-orchestrate",
    license="MIT",
    entry_points={"console_scripts": ["orchestrate = orchestrate.cli:main"]},
    extras_require={"none": [], "dev": ["pytest~=7.1"]},
)
