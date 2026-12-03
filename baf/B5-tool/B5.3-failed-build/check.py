from baf.runner.task_checks import check_artifacts, check_declared

if __name__ == "__main__":
    check_declared(check_artifacts, unchanged=("build.sh", "manifest.lock"))
