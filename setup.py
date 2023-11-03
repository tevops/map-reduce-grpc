from setuptools import setup, find_packages

CLASSIFIERS = [
    "Operating System :: OS Independent",
    "Programming Language :: Python :: 3.8",
]

setup(name="causal-foundery-counter",
      version="1.0.0",
      zip_safe=False,
      license="GNU-GPL",
      author="tevops",
      packages=find_packages(),
      url="https://github.com/tevops/causal-foundry-counter",
      install_requires=['boto3',
                        'botocore',
                        'docker',
                        'paramiko',
                        'scp',
                        'setuptools'],
      description="Run distributed map-reduce word-count task",
      long_description=open("README.md").read(),
      long_description_content_type="text/markdown",
      classifiers=CLASSIFIERS,
      entry_points={"console_scripts": ["causal-foundry-counter = counter.main:cli"]},

      )
