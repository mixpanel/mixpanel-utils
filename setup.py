from setuptools import setup

setup(
    name='mixpanel-utils',
    packages=['mixpanel_utils'],
    package_dir={'':'src'},
    version='3.0.1',
    description='Utilities-only module for exporting and importing data into Mixpanel. NOT for server-side app tracking.',
    long_description='A utilities-only module for exporting and importing data into Mixpanel via their APIs. This is NOT for server-side app tracking. Service Account authentication required.',
    author='Jared McFarland',
    author_email='jared@mixpanel.com',
    url='https://github.com/mixpanel/mixpanel-utils',
    python_requires='>=3.9',
    classifiers=[
        'Programming Language :: Python :: 3',
        'Programming Language :: Python :: 3.9',
        'Programming Language :: Python :: 3.10',
        'Programming Language :: Python :: 3.11',
        'Programming Language :: Python :: 3.12',
        'Programming Language :: Python :: 3.13',
        'Programming Language :: Python :: 3.14',
        'Programming Language :: Python :: 3.15',
    ],
)
