"""The function that stops the job when a data quality check fails."""


def stop_if_problems(results):
    """Show the check results, then raise an error if any check found a problem.

    results has two columns: check_name and problem_count. 0 means the check passed.
    NULL also fails, because it means the check could not be calculated.
    An error in a notebook fails its job task, so the tasks after it do not run.
    """
    results.show(100, truncate=False)

    failed = results.filter("problem_count <> 0 OR problem_count IS NULL").count()
    if failed > 0:
        raise Exception(f"{failed} data quality check(s) failed. See the table above.")
