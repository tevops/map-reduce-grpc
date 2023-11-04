from setuptools import setup, find_packages
with open("requirements.txt", "r") as reqs:
    requirements = reqs.read().split("\n")

CLASSIFIERS = [
    "Operating System :: OS Independent",
    "Programming Language :: Python :: 3.8",
]

setup(
    version="1.0.0",
    zip_safe=False,
    license="GNU-GPL",
    author="tevops",
    classifiers=CLASSIFIERS,
    packages=find_packages(),
    install_requires=requirements,
    name="causal-foundery-counter",
    long_description=open("README.md").read(),
    long_description_content_type="text/markdown",
    description="Run distributed map-reduce word-count task",
    url="https://github.com/tevops/causal-foundry-counter",
    entry_points={"console_scripts": ["causal-foundry-counter = counter.main:cli"]},
)
