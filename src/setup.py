#!/usr/bin/env python

from setuptools import setup, find_packages

setup(
    name='scraper_manager',
    version='3.0.0',
    description='Queue-driven stock market scraper with RabbitMQ scheduler/worker runtime',
    author='Lucas Ward',
    author_email='lward@ipponusa.com',
    url='https://github.com/lward27/scraper_manager',
    packages=find_packages(),
    python_requires='>=3.11',
    install_requires=[
        'aiohttp==3.14.5',
        'aio-pika==10.2.3',
        'certifi==2026.11.20',
    ],
)
