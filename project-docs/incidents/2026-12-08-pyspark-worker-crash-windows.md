# 2026-12-08: local PySpark tests crash on Windows

## Symptom

The first Spark test on my laptop failed, while the plain Python tests passed:

```
org.apache.spark.SparkException: Python worker exited unexpectedly (crashed)
Caused by: java.io.EOFException
```

There was no Python traceback anywhere. Only operations that need a Python worker failed, like `createDataFrame` from a list followed by `collect`. Windows 11, Python 3.12.10, Java 17, pyspark 3.5.2. It blocked me for about an hour; nothing but my laptop was affected.

## How I narrowed it down

I used a small script that starts Spark and collects one row, and changed one thing at a time.

| Guess | Test | Result |
| --- | --- | --- |
| The space in the project path | Python without a space, then a new venv in a folder without spaces | still crashed |
| The worker can't connect back to the JVM | `SPARK_LOCAL_IP=127.0.0.1` | still crashed |
| The worker module doesn't import | `python -c "import pyspark.worker"` | imports fine |
| A Python error I'm not seeing | turned on the worker fault handler | prints nothing |
| This pyspark version | other 3.5 versions in a throwaway venv | 3.5.2 to 3.5.5 crash, 3.5.10 works |

## Cause

A bug in the PySpark 3.5 Python worker on Windows. I saw it in 3.5.2, 3.5.3, 3.5.4 and 3.5.5, and not in 3.5.10. I didn't test 3.5.6 to 3.5.9, so I don't know which release fixed it.

## Fix

Moved the dev dependency to 3.5.10 and updated the lockfile. PySpark is only a dev dependency (Databricks brings its own Spark), so nothing that runs in the workspace changed. Two days later I moved to 4.0.5 to match the serverless environment, and that works on the same laptop.

## Lessons

- A crash without a Python traceback, when the module imports fine, points at the library build. I should have tried another version before paths and network settings.
- Changing one thing at a time felt slow, but it's why I can say what the cause wasn't.
- Experiments go in a throwaway venv, so they never touch the project's lockfile.
