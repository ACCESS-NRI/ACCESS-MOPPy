"""Unit tests for batch CMORiser functionality."""

# Security: All subprocess usage in this file is for mocking in unit tests
# ruff: noqa: S603, S607
# bandit: skip
# semgrep: skip

import json
import sqlite3
from pathlib import Path
from unittest.mock import Mock, mock_open, patch

import pytest

from access_moppy.batch_cmoriser import (
    MONITOR_GONE_CONFIRMATIONS,
    SIDECAR_FILENAME,
    compute_monitor_walltime,
    create_job_script,
    create_monitor_script,
    finalize_monitor,
    find_resume_checkpoint,
    format_pbs_error,
    format_walltime,
    ingest_status_files,
    main,
    monitor_loop,
    monitor_main,
    parse_walltime,
    qstat_full,
    qstat_many,
    qstat_state,
    reconcile_one,
    start_dashboard,
    submit_job,
    wait_for_jobs,
)
from access_moppy.task_status import (
    TaskStatusFile,
    enqueue_monitor_request,
    read_status,
    take_monitor_requests,
    variable_dir,
)
from access_moppy.tracking import TaskTracker
from tests.mocks.mock_pbs import MockPBSManager, mock_qsub_success


def _write_completed_output(
    path: Path,
    start_year: int,
    end_year: int,
    *,
    marked_complete: bool = True,
    extra_attrs: dict | None = None,
) -> None:
    import cftime
    import netCDF4 as nc

    path.parent.mkdir(parents=True, exist_ok=True)
    with nc.Dataset(path, "w") as dataset:
        dataset.setncatts(
            {
                "experiment_id": "historical",
                "source_id": "ACCESS-ESM1-5",
                "variant_label": "r1i1p1f1",
                "variable_id": "tas",
                **(extra_attrs or {}),
            }
        )
        dataset.createDimension("time", 2)
        time_var = dataset.createVariable("time", "f8", ("time",))
        time_var.units = "days since 1850-01-01"
        time_var.calendar = "proleptic_gregorian"
        time_var[:] = nc.date2num(
            [
                cftime.DatetimeProlepticGregorian(start_year, 1, 1),
                cftime.DatetimeProlepticGregorian(end_year, 12, 31),
            ],
            units=time_var.units,
            calendar=time_var.calendar,
        )
    if marked_complete:
        marker = path.parent / ".moppy_complete" / f"{path.name}.done"
        marker.parent.mkdir(exist_ok=True)
        marker.write_text("complete\n")


_POINT_6HR = "atmos.ta.tpt-p3-hxy-air.6hr.glb"
_POINT_6HR_ATTRS = {
    "variable_id": "ta",
    "branding_suffix": "tpt-p3-hxy-air",
    "frequency": "6hr",
    "region": "glb",
}


def _write_time_file(
    path: Path,
    times,
    *,
    marked_complete: bool = True,
    bounds=None,
    extra_attrs: dict | None = None,
) -> None:
    """Write a file holding only *times* (cftime) and the resume facets."""
    import netCDF4 as nc

    units, calendar = "days since 0001-01-01 00:00:00", "proleptic_gregorian"
    path.parent.mkdir(parents=True, exist_ok=True)
    with nc.Dataset(path, "w") as dataset:
        dataset.setncatts(
            {
                "experiment_id": "historical",
                "source_id": "ACCESS-ESM1-5",
                "variant_label": "r1i1p1f1",
                **(extra_attrs or _POINT_6HR_ATTRS),
            }
        )
        dataset.createDimension("time", len(times))
        time_var = dataset.createVariable("time", "f8", ("time",))
        time_var.units = units
        time_var.calendar = calendar
        time_var[:] = nc.date2num(list(times), units=units, calendar=calendar)
        if bounds is not None:
            time_var.bounds = "time_bnds"
            dataset.createDimension("bnds", 2)
            bnds = dataset.createVariable("time_bnds", "f8", ("time", "bnds"))
            bnds[:] = nc.date2num(
                [list(pair) for pair in bounds], units=units, calendar=calendar
            )
    if marked_complete:
        marker = path.parent / ".moppy_complete" / f"{path.name}.done"
        marker.parent.mkdir(exist_ok=True)
        marker.write_text("complete\n")


def _point_6hr_year(year: int):
    """First two samples and the closing sample of one 6-hourly point year."""
    import cftime

    return [
        cftime.DatetimeProlepticGregorian(year, 1, 1, 6),
        cftime.DatetimeProlepticGregorian(year, 1, 1, 12),
        cftime.DatetimeProlepticGregorian(year + 1, 1, 1, 0),
    ]


def _find_point_6hr_checkpoint(output_root, first_year, last_year):
    return find_resume_checkpoint(
        output_root,
        _POINT_6HR,
        experiment_id="historical",
        source_id="ACCESS-ESM1-5",
        variant_label="r1i1p1f1",
        input_files=[
            Path(f"aiihca.pj-{year:04d}{month:02d}_6hr.nc")
            for year in range(first_year, last_year + 1)
            for month in range(1, 13)
        ],
    )


class TestResumeCheckpoint:
    @pytest.mark.unit
    def test_rejects_non_positive_split_years(self, tmp_path):
        with pytest.raises(ValueError, match="positive integer"):
            find_resume_checkpoint(
                tmp_path,
                "Amon.tas",
                experiment_id="historical",
                source_id="ACCESS-ESM1-5",
                variant_label="r1i1p1f1",
                input_files=[tmp_path / "atmos-185001_mon.nc"],
                split_years=0,
            )

    @pytest.mark.unit
    def test_resumes_after_last_contiguous_split_in_existing_version(self, tmp_path):
        output_root = tmp_path / "drs"
        version = output_root / "some" / "v20260801"
        _write_completed_output(version / "tas_1850-1859.nc", 1850, 1859)
        _write_completed_output(version / "tas_1860-1869.nc", 1860, 1869)
        input_files = [
            tmp_path / f"atmos-{year}01_mon.nc" for year in range(1850, 1880)
        ]

        checkpoint = find_resume_checkpoint(
            output_root,
            "Amon.tas",
            experiment_id="historical",
            source_id="ACCESS-ESM1-5",
            variant_label="r1i1p1f1",
            input_files=input_files,
            split_years=10,
        )

        assert checkpoint is not None
        assert checkpoint.next_year == 1870
        assert checkpoint.version_date == "20260801"
        assert checkpoint.complete is False

    @pytest.mark.unit
    def test_rejects_incomplete_final_split(self, tmp_path):
        output_root = tmp_path / "drs"
        version = output_root / "some" / "v20260801"
        _write_completed_output(version / "tas_1850-1859.nc", 1850, 1859)
        _write_completed_output(
            version / "tas_1860-1868.nc", 1860, 1868, marked_complete=False
        )
        input_files = [
            tmp_path / f"atmos-{year}01_mon.nc" for year in range(1850, 1880)
        ]

        checkpoint = find_resume_checkpoint(
            output_root,
            "Amon.tas",
            experiment_id="historical",
            source_id="ACCESS-ESM1-5",
            variant_label="r1i1p1f1",
            input_files=input_files,
            split_years=10,
        )

        assert checkpoint is not None
        assert checkpoint.next_year == 1860

    @pytest.mark.unit
    def test_rewrites_newest_unmarked_legacy_split(self, tmp_path):
        output_root = tmp_path / "drs"
        version = output_root / "some" / "v20260801"
        _write_completed_output(version / "tas_1850-1859.nc", 1850, 1859)
        _write_completed_output(
            version / "tas_1860-1869.nc", 1860, 1869, marked_complete=False
        )
        input_files = [
            tmp_path / f"atmos-{year}01_mon.nc" for year in range(1850, 1880)
        ]

        checkpoint = find_resume_checkpoint(
            output_root,
            "Amon.tas",
            experiment_id="historical",
            source_id="ACCESS-ESM1-5",
            variant_label="r1i1p1f1",
            input_files=input_files,
            split_years=10,
        )

        assert checkpoint is not None
        assert checkpoint.next_year == 1860

    @pytest.mark.unit
    def test_stops_at_an_unmarked_split_before_later_marked_ones(self, tmp_path):
        """An unmarked file is never trusted, even with marked files after it."""
        output_root = tmp_path / "drs"
        version = output_root / "some" / "v20260801"
        _write_completed_output(version / "tas_1850-1859.nc", 1850, 1859)
        _write_completed_output(
            version / "tas_1860-1869.nc", 1860, 1869, marked_complete=False
        )
        _write_completed_output(version / "tas_1870-1879.nc", 1870, 1879)
        input_files = [
            tmp_path / f"atmos-{year}01_mon.nc" for year in range(1850, 1890)
        ]

        checkpoint = find_resume_checkpoint(
            output_root,
            "Amon.tas",
            experiment_id="historical",
            source_id="ACCESS-ESM1-5",
            variant_label="r1i1p1f1",
            input_files=input_files,
            split_years=10,
        )

        assert checkpoint is not None
        assert checkpoint.next_year == 1860
        assert checkpoint.complete is False

    @pytest.mark.unit
    def test_reports_complete_timeseries(self, tmp_path):
        output_root = tmp_path / "drs"
        version = output_root / "some" / "v20260801"
        _write_completed_output(version / "tas_1850-1859.nc", 1850, 1859)
        input_files = [
            tmp_path / f"atmos-{year}01_mon.nc" for year in range(1850, 1860)
        ]

        checkpoint = find_resume_checkpoint(
            output_root,
            "Amon.tas",
            experiment_id="historical",
            source_id="ACCESS-ESM1-5",
            variant_label="r1i1p1f1",
            input_files=input_files,
            split_years=10,
        )

        assert checkpoint is not None
        assert checkpoint.complete is True
        assert checkpoint.next_year is None

    @staticmethod
    def _cmip7_attrs(branding, frequency="mon", region="glb"):
        return {
            "variable_id": "tas",
            "branding_suffix": branding,
            "frequency": frequency,
            "region": region,
        }

    @pytest.mark.unit
    def test_resumes_cmip7_compound_name(self, tmp_path):
        # Regression: the CMIP6-style parse turned the CMIP7 name into
        # 'tas.tavg-h2m-hxy-u.mon.glb', so no file ever matched variable_id
        # and every resume silently started again from the first year.
        output_root = tmp_path / "drs"
        version = output_root / "tas" / "tavg-h2m-hxy-u" / "g115" / "v20260801"
        attrs = self._cmip7_attrs("tavg-h2m-hxy-u")
        _write_completed_output(version / "a.nc", 1850, 1859, extra_attrs=attrs)
        _write_completed_output(version / "b.nc", 1860, 1869, extra_attrs=attrs)
        input_files = [
            tmp_path / f"atmos-{year}01_mon.nc" for year in range(1850, 1880)
        ]

        checkpoint = find_resume_checkpoint(
            output_root,
            "atmos.tas.tavg-h2m-hxy-u.mon.glb",
            experiment_id="historical",
            source_id="ACCESS-ESM1-5",
            variant_label="r1i1p1f1",
            input_files=input_files,
        )

        assert checkpoint is not None
        assert checkpoint.next_year == 1870
        assert checkpoint.version_date == "20260801"

    @pytest.mark.unit
    def test_cmip7_ignores_other_branding_of_same_variable_id(self, tmp_path):
        # tas, tasmax and tasmin all write variable_id 'tas' in CMIP7. A
        # complete tavg series must not be taken as a tmaxavg checkpoint.
        output_root = tmp_path / "drs"
        version = output_root / "tas" / "tavg-h2m-hxy-u" / "g115" / "v20260801"
        attrs = self._cmip7_attrs("tavg-h2m-hxy-u")
        _write_completed_output(version / "a.nc", 1850, 1859, extra_attrs=attrs)
        input_files = [
            tmp_path / f"atmos-{year}01_mon.nc" for year in range(1850, 1860)
        ]

        checkpoint = find_resume_checkpoint(
            output_root,
            "atmos.tas.tmaxavg-h2m-hxy-u.mon.glb",
            experiment_id="historical",
            source_id="ACCESS-ESM1-5",
            variant_label="r1i1p1f1",
            input_files=input_files,
        )

        assert checkpoint is None

    @pytest.mark.unit
    def test_cmip7_daily_uses_daily_split_years(self, tmp_path):
        # The CMIP6 table parser falls back to 'mon' (10-year splits) for
        # CMIP7 names; a daily variable splits every 5 years.
        output_root = tmp_path / "drs"
        version = output_root / "tas" / "tavg-h2m-hxy-u" / "g115" / "v20260801"
        attrs = self._cmip7_attrs("tavg-h2m-hxy-u", frequency="day")
        _write_completed_output(version / "a.nc", 1850, 1854, extra_attrs=attrs)
        _write_completed_output(version / "b.nc", 1855, 1859, extra_attrs=attrs)
        input_files = [
            tmp_path / f"atmos-{year}01_dai.nc" for year in range(1850, 1870)
        ]

        checkpoint = find_resume_checkpoint(
            output_root,
            "atmos.tas.tavg-h2m-hxy-u.day.glb",
            experiment_id="historical",
            source_id="ACCESS-ESM1-5",
            variant_label="r1i1p1f1",
            input_files=input_files,
        )

        assert checkpoint is not None
        assert checkpoint.next_year == 1860

    @pytest.mark.unit
    def test_point_subdaily_resumes_after_year_closing_sample(self, tmp_path):
        # Regression: each yearly tpt file ends on the next year's 01-01 00:00
        # sample, so its last year read one too high, no file matched its split
        # and every resume of a point sub-daily variable restarted from year 1.
        version = tmp_path / "drs" / "ta" / "v20261019"
        for year in range(101, 111):
            _write_time_file(version / f"ta_{year}.nc", _point_6hr_year(year))

        checkpoint = _find_point_6hr_checkpoint(tmp_path / "drs", 101, 120)

        assert checkpoint is not None
        assert checkpoint.next_year == 111
        assert checkpoint.version_date == "20261019"
        assert checkpoint.complete is False

    @pytest.mark.unit
    def test_point_subdaily_reports_complete_timeseries(self, tmp_path):
        version = tmp_path / "drs" / "ta" / "v20261019"
        for year in range(101, 104):
            _write_time_file(version / f"ta_{year}.nc", _point_6hr_year(year))

        checkpoint = _find_point_6hr_checkpoint(tmp_path / "drs", 101, 103)

        assert checkpoint is not None
        assert checkpoint.complete is True
        assert checkpoint.next_year is None

    @pytest.mark.unit
    def test_point_subdaily_rewrites_unmarked_final_year(self, tmp_path):
        version = tmp_path / "drs" / "ta" / "v20261019"
        for year in (101, 102):
            _write_time_file(version / f"ta_{year}.nc", _point_6hr_year(year))
        _write_time_file(
            version / "ta_103.nc", _point_6hr_year(103), marked_complete=False
        )

        checkpoint = _find_point_6hr_checkpoint(tmp_path / "drs", 101, 110)

        assert checkpoint is not None
        assert checkpoint.next_year == 103

    @pytest.mark.unit
    def test_bounded_subdaily_file_is_not_shifted_back_a_year(self, tmp_path):
        # Only point series carry the closing sample. A file with time bounds
        # that reaches into the next year really does end in that year.
        from datetime import timedelta

        times = _point_6hr_year(101)
        bounds = [(t - timedelta(hours=6), t) for t in times]
        version = tmp_path / "drs" / "ta" / "v20261019"
        _write_time_file(version / "ta_101.nc", times, bounds=bounds)

        assert _find_point_6hr_checkpoint(tmp_path / "drs", 101, 110) is None

    @pytest.mark.unit
    def test_point_subdaily_resume_matches_writer_chunks(self, tmp_path):
        # The checkpoint must agree with how CMORiser._iter_time_chunks splits
        # a point series, so write real chunks and resume from them.
        import cftime
        import numpy as np
        import xarray as xr

        from access_moppy.base import CMORiser

        units, calendar = "days since 0001-01-01 00:00:00", "proleptic_gregorian"
        start = cftime.date2num(
            cftime.DatetimeProlepticGregorian(101, 1, 1), units, calendar
        )
        times = start + np.arange(1, 3 * 365 * 4 + 1) * 0.25  # to 0104-01-01 00:00
        ds = xr.Dataset(
            {"ta": ("time", np.ones(times.size))},
            coords={"time": ("time", times, {"units": units, "calendar": calendar})},
        )
        version = tmp_path / "drs" / "ta" / "v20261019"
        chunks = list(object.__new__(CMORiser)._iter_time_chunks(ds, split_years=1))
        for i, chunk in enumerate(chunks[:2]):
            decoded = cftime.num2date(chunk["time"].values, units, calendar)
            _write_time_file(version / f"ta_{i}.nc", decoded)

        checkpoint = _find_point_6hr_checkpoint(tmp_path / "drs", 101, 103)

        assert [c.sizes["time"] for c in chunks] == [365 * 4] * 3
        assert checkpoint is not None
        assert checkpoint.next_year == 103


class TestBatchCmoriser:
    """Unit tests for batch processing functions."""

    @patch("jinja2.Template")
    @patch("access_moppy.batch_cmoriser.files")
    @patch("os.chmod")
    @pytest.mark.unit
    def test_create_job_script(self, mock_chmod, mock_files, mock_template, temp_dir):
        """Test job script creation."""
        # Mock template files
        mock_file_obj = Mock()
        mock_file_obj.read.return_value = "mock template"
        mock_files.return_value.joinpath.return_value.open.return_value.__enter__.return_value = mock_file_obj

        # Mock template rendering
        mock_template_instance = Mock()
        mock_template_instance.render.return_value = "rendered script"
        mock_template.return_value = mock_template_instance

        config = {
            "cpus_per_node": 4,
            "mem": "16GB",
            "walltime": "01:00:00",
            "experiment_id": "historical",
        }

        with patch("builtins.open", mock_open()) as mock_file:
            result = create_job_script("Amon.tas", config, "/db/path", temp_dir)

        # Verify script was created in per-variable subdirectory under logs/
        expected_path = temp_dir / "logs" / "Amon_tas" / "cmor_Amon_tas.sh"
        assert result == expected_path
        mock_file.assert_called()
        mock_chmod.assert_called()

    @patch("jinja2.Template")
    @patch("access_moppy.batch_cmoriser.files")
    @patch("os.chmod")
    @pytest.mark.unit
    def test_create_job_script_with_variable_resources(
        self, mock_chmod, mock_files, mock_template, temp_dir
    ):
        """Test job script creation with variable-specific resource overrides."""
        mock_file_obj = Mock()
        mock_file_obj.read.return_value = "mock template"
        mock_files.return_value.joinpath.return_value.open.return_value.__enter__.return_value = mock_file_obj

        mock_pbs_template = Mock()
        mock_python_template = Mock()
        mock_pbs_template.render.return_value = "pbs script"
        mock_python_template.render.return_value = "python script"
        mock_template.side_effect = [mock_pbs_template, mock_python_template]

        config = {
            "cpus_per_node": 4,
            "mem": "16GB",
            "walltime": "01:00:00",
            "experiment_id": "historical",
            "variable_resources": {
                "Amon.tas": {
                    "cpus_per_node": 8,
                    "mem": "32GB",
                }
            },
        }

        with patch("builtins.open", mock_open()):
            create_job_script("Amon.tas", config, "/db/path", temp_dir)

        python_render_call = mock_python_template.render.call_args.kwargs
        pbs_render_call = mock_pbs_template.render.call_args.kwargs

        assert python_render_call["config"]["cpus_per_node"] == 8
        assert python_render_call["config"]["mem"] == "32GB"
        assert pbs_render_call["config"]["cpus_per_node"] == 8
        assert pbs_render_call["config"]["mem"] == "32GB"
        mock_chmod.assert_called()

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "extra, recreate_every",
        [
            ({"source_partition_years": 10}, 8),  # default when partitioned
            ({"source_partition_years": 10, "dask_recreate_every": 4}, 4),
            ({"source_partition_years": 10, "dask_recreate_every": None}, None),
            ({"source_partition_years": 10, "dask_recreate_every": 0}, None),
            ({}, None),  # unpartitioned
            (
                {
                    "source_partition_years": 10,
                    "variable_resources": {"Amon.tas": {"dask_recreate_every": 2}},
                },
                2,
            ),
        ],
    )
    def test_create_job_script_resolves_dask_recreate_every(
        self, temp_dir, extra, recreate_every
    ):
        config = {
            "cpus_per_node": 4,
            "mem": "16GB",
            "walltime": "01:00:00",
            "experiment_id": "historical",
            "split_years": "auto",
            **extra,
        }
        original = dict(config)

        create_job_script("Amon.tas", config, temp_dir / "cmor_tasks.db", temp_dir)

        rendered = (temp_dir / "logs" / "Amon_tas" / "cmor_Amon_tas.py").read_text()
        compile(rendered, "cmor_Amon_tas.py", "exec")
        if recreate_every is None:
            assert "cluster_recreate_due" not in rendered
        else:
            assert (
                f"len(input_partitions),\n                {recreate_every},\n"
                in rendered
            )
        # The default goes into the rendered scripts only, not the caller's config.
        assert config == original

    @patch("subprocess.Popen")
    @patch("pathlib.Path.exists", return_value=True)
    @pytest.mark.unit
    def test_start_dashboard_success(self, mock_exists, mock_popen):
        """Test dashboard starts with valid python script path."""
        start_dashboard("/tmp/dashboard.py", "/tmp/tracker.db")

        assert mock_exists.called
        mock_popen.assert_called_once()
        _, kwargs = mock_popen.call_args
        assert kwargs["env"]["CMOR_TRACKER_DB"] == "/tmp/tracker.db"

    @patch("subprocess.Popen")
    @patch("pathlib.Path.exists", return_value=False)
    @pytest.mark.unit
    def test_start_dashboard_missing_script(self, mock_exists, mock_popen):
        """Test dashboard startup fails cleanly when script does not exist."""
        start_dashboard("/tmp/dashboard.py", "/tmp/tracker.db")

        assert mock_exists.called
        mock_popen.assert_not_called()

    @patch("subprocess.Popen")
    @patch("pathlib.Path.exists", return_value=True)
    @pytest.mark.unit
    def test_start_dashboard_invalid_extension(self, mock_exists, mock_popen):
        """Test dashboard startup rejects non-python script files."""
        start_dashboard("/tmp/dashboard.txt", "/tmp/tracker.db")

        assert mock_exists.called
        mock_popen.assert_not_called()

    @patch("subprocess.Popen")
    @patch("pathlib.Path.exists", return_value=True)
    @pytest.mark.unit
    def test_start_dashboard_path_traversal(self, mock_exists, mock_popen):
        """Test dashboard startup rejects traversal-like paths."""
        start_dashboard("../dashboard.py", "/tmp/tracker.db")

        assert mock_exists.called
        mock_popen.assert_not_called()

    @patch("subprocess.run")
    @pytest.mark.unit
    def test_submit_job_success(self, mock_run):
        """Test successful job submission."""
        mock_run.return_value = mock_qsub_success()

        job_id = submit_job("/path/to/script.sh")

        assert job_id is not None
        assert len(job_id) > 0
        mock_run.assert_called_once()

    @patch("subprocess.run")
    @pytest.mark.unit
    def test_submit_job_failure(self, mock_run):
        """Test failed job submission."""
        import subprocess  # nosec  # Only used for mocking CalledProcessError in tests

        mock_run.side_effect = subprocess.CalledProcessError(
            returncode=1,
            cmd=["qsub", "/path/to/script.sh"],
            stderr="qsub: job rejected by server",
        )

        job_id = submit_job("/path/to/script.sh")

        assert job_id is None

    @patch("subprocess.run")
    @pytest.mark.unit
    def test_submit_job_invalid_script_path(self, mock_run):
        """Test invalid script paths are rejected before submission."""
        job_id = submit_job("../unsafe_script.sh")

        assert job_id is None
        mock_run.assert_not_called()

    @patch("time.sleep")
    @patch("subprocess.run")
    @pytest.mark.unit
    def test_wait_for_jobs_completes_when_jobs_leave_queue(self, mock_run, mock_sleep):
        """Test wait loop exits once queued jobs are no longer reported by qstat."""
        running_result = Mock(stdout="1234.server R")
        done_result = Mock(stdout="")
        mock_run.side_effect = [running_result, done_result]

        wait_for_jobs(["1234.server"], poll_interval=0)

        assert mock_sleep.called
        assert mock_run.call_count == 2

    @patch("time.sleep")
    @patch("subprocess.run")
    @pytest.mark.unit
    def test_wait_for_jobs_handles_timeout(self, mock_run, mock_sleep):
        """Test timeout during qstat keeps job running until next successful poll."""
        import subprocess

        done_result = Mock(stdout="")
        mock_run.side_effect = [
            subprocess.TimeoutExpired(cmd=["qstat", "-x", "1234.server"], timeout=30),
            done_result,
        ]

        wait_for_jobs(["1234.server"], poll_interval=0)

        assert mock_sleep.called
        assert mock_run.call_count == 2

    @patch("time.sleep")
    @patch("subprocess.run")
    @pytest.mark.unit
    def test_wait_for_jobs_skips_invalid_job_ids(self, mock_run, mock_sleep):
        """Test invalid job IDs are ignored safely."""
        wait_for_jobs(["invalid job id"], poll_interval=0)

        assert mock_sleep.called
        mock_run.assert_not_called()

    @pytest.mark.unit
    def test_mock_pbs_manager(self):
        """Test the MockPBSManager functionality."""
        with MockPBSManager() as pbs:
            # Submit a mock job
            job_id = submit_job("/mock/script.sh")

            assert job_id is not None

            # Extract the numeric part of the job ID (remove .gadi-pbs suffix)
            job_id_key = job_id.split(".")[0] if "." in job_id else job_id

            # Test job state changes
            pbs.mark_job_running(job_id_key)
            pbs.mark_job_completed(job_id_key)

            # Verify job is tracked
            assert job_id_key in pbs.submitted_jobs
            assert pbs.submitted_jobs[job_id_key]["status"] == "C"


class TestMainScriptDir:
    """Tests for script_dir resolution in main()."""

    BASE_CONFIG = {
        "variables": ["Amon.tas"],
        "experiment_id": "historical",
        "source_id": "ACCESS-ESM1-5",
        "variant_label": "r1i1p1f1",
        "grid_label": "gn",
        "activity_id": "CMIP",
        "input_folder": "/input",
        "output_folder": "/output",
    }

    def _run_main(self, config, tmp_path, monkeypatch):
        """Helper: run main() with a given config dict inside tmp_path."""
        config_file = tmp_path / "config.yml"
        config_file.write_text("")

        # Redirect output_folder into tmp_path so mkdir succeeds in CI
        config = {**config, "output_folder": str(tmp_path / "output")}

        monkeypatch.setattr("sys.argv", ["moppy-cmorise", str(config_file)])
        monkeypatch.chdir(tmp_path)

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch("access_moppy.batch_cmoriser.TaskTracker"),
            patch("access_moppy.batch_cmoriser.start_dashboard"),
            patch("access_moppy.batch_cmoriser.files"),
            patch(
                "access_moppy.batch_cmoriser.create_job_script",
                return_value=tmp_path / "job.sh",
            ),
            patch(
                "access_moppy.batch_cmoriser.create_monitor_script",
                return_value=tmp_path / "moppy_monitor.sh",
            ),
            patch(
                "access_moppy.batch_cmoriser.submit_job", return_value="12345.gadi-pbs"
            ),
        ):
            main()

    @pytest.mark.unit
    def test_main_creates_default_script_dir(self, tmp_path, monkeypatch):
        """When script_dir is absent from config, output_folder is used as the
        script/log directory."""
        self._run_main(self.BASE_CONFIG.copy(), tmp_path, monkeypatch)

        assert (tmp_path / "output").is_dir()

    @pytest.mark.unit
    def test_main_creates_custom_script_dir(self, tmp_path, monkeypatch):
        """When script_dir is set in config, that directory is created."""
        config = {**self.BASE_CONFIG, "script_dir": str(tmp_path / "my_scripts")}
        self._run_main(config, tmp_path, monkeypatch)

        assert (tmp_path / "my_scripts").is_dir()

    @pytest.mark.unit
    def test_main_exits_when_monitor_submit_returns_none(
        self, tmp_path, monkeypatch, capsys
    ):
        """If qsub-ing the monitor fails (submit_job returns None), main exits 1
        with an explanatory message."""
        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        config = {**self.BASE_CONFIG, "output_folder": str(tmp_path / "output")}

        monkeypatch.setattr("sys.argv", ["moppy-cmorise", str(config_file)])
        monkeypatch.chdir(tmp_path)

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch("access_moppy.batch_cmoriser.TaskTracker"),
            patch("access_moppy.batch_cmoriser.start_dashboard"),
            patch("access_moppy.batch_cmoriser.files"),
            patch(
                "access_moppy.batch_cmoriser.create_monitor_script",
                return_value=tmp_path / "moppy_monitor.sh",
            ),
            patch(
                "access_moppy.batch_cmoriser.submit_job",
                return_value=None,  # qsub fails
            ),
        ):
            with pytest.raises(SystemExit) as excinfo:
                main()

        assert excinfo.value.code == 1
        captured = capsys.readouterr()
        assert "Failed to submit monitor job" in captured.out

    @pytest.mark.unit
    def test_main_does_not_wait_by_default(self, tmp_path, monkeypatch):
        """Without wait_for_completion in config, main exits without polling."""
        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        config = {**self.BASE_CONFIG, "output_folder": str(tmp_path / "output")}

        monkeypatch.setattr("sys.argv", ["moppy-cmorise", str(config_file)])
        monkeypatch.chdir(tmp_path)

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch("access_moppy.batch_cmoriser.TaskTracker"),
            patch("access_moppy.batch_cmoriser.start_dashboard"),
            patch("access_moppy.batch_cmoriser.files"),
            patch(
                "access_moppy.batch_cmoriser.create_monitor_script",
                return_value=tmp_path / "moppy_monitor.sh",
            ),
            patch(
                "access_moppy.batch_cmoriser.submit_job",
                return_value="42.gadi-pbs",
            ),
            patch("access_moppy.batch_cmoriser.wait_for_jobs") as mock_wait,
        ):
            main()

        mock_wait.assert_not_called()

    @pytest.mark.unit
    def test_main_waits_when_config_requests_it(self, tmp_path, monkeypatch):
        """When wait_for_completion=true, main calls wait_for_jobs for the monitor's
        PBS job ID (not for each sub-job — the monitor handles those internally)."""
        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        config = {
            **self.BASE_CONFIG,
            "output_folder": str(tmp_path / "output"),
            "wait_for_completion": True,
        }

        monkeypatch.setattr("sys.argv", ["moppy-cmorise", str(config_file)])
        monkeypatch.chdir(tmp_path)

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch("access_moppy.batch_cmoriser.TaskTracker"),
            patch("access_moppy.batch_cmoriser.start_dashboard"),
            patch("access_moppy.batch_cmoriser.files"),
            patch(
                "access_moppy.batch_cmoriser.create_monitor_script",
                return_value=tmp_path / "moppy_monitor.sh",
            ),
            patch(
                "access_moppy.batch_cmoriser.submit_job",
                return_value="42.gadi-pbs",
            ),
            patch("access_moppy.batch_cmoriser.wait_for_jobs") as mock_wait,
        ):
            main()

        mock_wait.assert_called_once_with(["42.gadi-pbs"])

    @pytest.mark.unit
    def test_main_writes_sidecar_file(self, tmp_path, monkeypatch):
        """The sidecar file is written after the monitor is qsub'd."""
        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        config = {**self.BASE_CONFIG, "output_folder": str(tmp_path / "output")}

        monkeypatch.setattr("sys.argv", ["moppy-cmorise", str(config_file)])
        monkeypatch.chdir(tmp_path)

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch("access_moppy.batch_cmoriser.TaskTracker"),
            patch("access_moppy.batch_cmoriser.start_dashboard"),
            patch("access_moppy.batch_cmoriser.files"),
            patch(
                "access_moppy.batch_cmoriser.create_monitor_script",
                return_value=tmp_path / "moppy_monitor.sh",
            ),
            patch(
                "access_moppy.batch_cmoriser.submit_job",
                return_value="42.gadi-pbs",
            ),
        ):
            main()

        sidecar = tmp_path / "output" / SIDECAR_FILENAME
        assert sidecar.exists()
        contents = sidecar.read_text().splitlines()
        assert contents[0] == "42.gadi-pbs"


class TestWalltimeHelpers:
    """Unit tests for walltime parsing and monitor walltime computation."""

    @pytest.mark.unit
    def test_parse_walltime_hms(self):
        assert parse_walltime("02:30:45") == 2 * 3600 + 30 * 60 + 45

    @pytest.mark.unit
    def test_parse_walltime_ms(self):
        """Two-component form is interpreted as MM:SS."""
        assert parse_walltime("05:30") == 5 * 60 + 30

    @pytest.mark.unit
    def test_parse_walltime_zero(self):
        assert parse_walltime("00:00:00") == 0

    @pytest.mark.unit
    def test_parse_walltime_invalid(self):
        with pytest.raises(ValueError):
            parse_walltime("not-a-walltime")

    @pytest.mark.unit
    def test_format_walltime_round_trip(self):
        for s in ("00:00:00", "01:00:00", "04:30:00", "23:59:59"):
            assert format_walltime(parse_walltime(s)) == s

    @pytest.mark.unit
    def test_format_walltime_zero_pads(self):
        assert format_walltime(65) == "00:01:05"

    @pytest.mark.unit
    def test_compute_monitor_walltime_default_only(self):
        """All variables use the top-level default walltime."""
        cfg = {
            "walltime": "02:00:00",
            "variables": ["Amon.tas", "Omon.tos"],
        }
        # max = 2h, +30min = 2:30
        assert compute_monitor_walltime(cfg) == "02:30:00"

    @pytest.mark.unit
    def test_compute_monitor_walltime_with_override(self):
        """variable_resources override is used when longer than default."""
        cfg = {
            "walltime": "02:00:00",
            "variables": ["Amon.tas", "Amon.cl"],
            "variable_resources": {"Amon.cl": {"walltime": "04:00:00"}},
        }
        # max = 4h (override), +30min = 4:30
        assert compute_monitor_walltime(cfg) == "04:30:00"

    @pytest.mark.unit
    def test_compute_monitor_walltime_override_shorter_than_default(self):
        """A shorter per-variable override is not used; default still wins."""
        cfg = {
            "walltime": "04:00:00",
            "variables": ["Amon.tas", "Amon.cl"],
            "variable_resources": {"Amon.cl": {"walltime": "01:00:00"}},
        }
        assert compute_monitor_walltime(cfg) == "04:30:00"

    @pytest.mark.unit
    def test_compute_monitor_walltime_no_walltime_in_config(self):
        """Without 'walltime' key, the helper falls back to its 02:00:00 default."""
        cfg = {"variables": ["Amon.tas"]}
        assert compute_monitor_walltime(cfg) == "02:30:00"

    @pytest.mark.unit
    def test_compute_monitor_walltime_allows_for_rolling_waves(self):
        cfg = {
            "walltime": "02:00:00",
            "variables": ["Amon.tas", "Amon.pr", "Amon.psl"],
            "max_inflight_jobs": 1,
        }
        assert compute_monitor_walltime(cfg) == "06:30:00"


class TestQstatHelpers:
    """Unit tests for qstat parsing and PBS error formatting."""

    SAMPLE_QSTAT = (
        "Job Id: 12345.gadi-pbs\n"
        "    Job_Name = cmor_Omon_zostoga\n"
        "    job_state = F\n"
        "    Exit_status = 271\n"
        "    comment = job killed: vmem 192GB exceeded limit 190GB\n"
        "    resources_used.mem = 186465316kb\n"
        "    resources_used.walltime = 00:34:18\n"
    )
    SAMPLE_QSTAT_JSON = """
    {
      "pbs_version": "2022.1.3",
      "pbs_server": "gadi-pbs",
      "Jobs": {
        "12345.gadi-pbs": {
          "job_state": "F",
          "Exit_status": 0,
          "queue": "normal",
          "project": "tm70",
          "Account_Name": "tm70",
          "exec_host": "gadi-cpu-clx-0001/0*4",
          "comment": "Job run",
          "ctime": "Thu Jun 04 01:00:00 2026",
          "etime": "Thu Jun 04 01:00:01 2026",
          "qtime": "Thu Jun 04 01:00:02 2026",
          "stime": "Thu Jun 04 01:01:00 2026",
          "mtime": "Thu Jun 04 01:30:00 2026",
          "resources_used": {
            "cpupercent": 95,
            "cput": "00:25:12",
            "mem": "6gb",
            "ncpus": 4,
            "vmem": "7gb",
            "walltime": "00:27:03"
          },
          "Resource_List": {
            "jobfs": "100mb",
            "mem": "8gb",
            "mpiprocs": 4,
            "ncpus": 4,
            "storage": "gdata/tm70+scratch/tm70",
            "walltime": "00:30:00"
          },
          "Submit_arguments": "-P tm70 /path/that/should/not/be/stored"
        }
      }
    }
    """

    @pytest.mark.unit
    def test_qstat_full_prefers_json_output(self):
        result = Mock(returncode=0, stdout=self.SAMPLE_QSTAT_JSON)
        with patch("subprocess.run", return_value=result):
            info = qstat_full("12345.gadi-pbs")

        assert info["qstat_format"] == "json"
        assert info["pbs_server"] == "gadi-pbs"
        assert info["job_state"] == "F"
        assert info["Exit_status"] == 0
        assert info["resources_used.walltime"] == "00:27:03"
        assert info["Resource_List.mem"] == "8gb"
        assert "Submit_arguments" not in info

    @pytest.mark.unit
    def test_qstat_many_fetches_multiple_jobs_in_one_call(self):
        payload = json.loads(self.SAMPLE_QSTAT_JSON)
        payload["Jobs"]["67890.gadi-pbs"] = {
            "job_state": "R",
            "queue": "normal",
        }
        result = Mock(returncode=0, stdout=json.dumps(payload))

        with patch("subprocess.run", return_value=result) as mock_run:
            info = qstat_many(["12345.gadi-pbs", "67890.gadi-pbs"])

        assert mock_run.call_count == 1
        assert info["12345.gadi-pbs"]["job_state"] == "F"
        assert info["67890.gadi-pbs"]["job_state"] == "R"

    @pytest.mark.unit
    def test_qstat_full_falls_back_to_text_parser(self):
        json_result = Mock(returncode=0, stdout="not json")
        text_result = Mock(returncode=0, stdout=self.SAMPLE_QSTAT)
        with patch("subprocess.run", side_effect=[json_result, text_result]):
            info = qstat_full("12345.gadi-pbs")

        assert info["qstat_format"] == "text"
        assert info["job_state"] == "F"
        assert info["Exit_status"] == "271"

    @pytest.mark.unit
    def test_qstat_full_falls_back_when_json_has_no_jobs(self):
        json_result = Mock(returncode=0, stdout='{"Jobs": {}}')
        text_result = Mock(returncode=0, stdout=self.SAMPLE_QSTAT)
        with patch("subprocess.run", side_effect=[json_result, text_result]):
            info = qstat_full("12345.gadi-pbs")

        assert info["qstat_format"] == "text"
        assert info["job_state"] == "F"

    @pytest.mark.unit
    def test_qstat_full_falls_back_when_json_job_payload_is_invalid(self):
        json_result = Mock(returncode=0, stdout='{"Jobs": {"12345.gadi-pbs": "bad"}}')
        text_result = Mock(returncode=0, stdout=self.SAMPLE_QSTAT)
        with patch("subprocess.run", side_effect=[json_result, text_result]):
            info = qstat_full("12345.gadi-pbs")

        assert info["qstat_format"] == "text"
        assert info["Exit_status"] == "271"

    @pytest.mark.unit
    def test_qstat_full_json_uses_only_job_when_key_differs(self):
        output = self.SAMPLE_QSTAT_JSON.replace("12345.gadi-pbs", "12345")
        result = Mock(returncode=0, stdout=output)
        with patch("subprocess.run", return_value=result):
            info = qstat_full("12345.gadi-pbs")

        assert info["qstat_format"] == "json"
        assert info["job_id"] == "12345"
        assert info["Resource_List.storage"] == "gdata/tm70+scratch/tm70"

    @pytest.mark.unit
    def test_qstat_full_json_ignores_non_mapping_resource_sections(self):
        output = """
        {
          "Jobs": {
            "12345.gadi-pbs": {
              "job_state": "F",
              "resources_used": "not-a-dict",
              "Resource_List": "not-a-dict"
            }
          }
        }
        """
        result = Mock(returncode=0, stdout=output)
        with patch("subprocess.run", return_value=result):
            info = qstat_full("12345.gadi-pbs")

        assert info == {
            "scheduler": "pbs",
            "qstat_format": "json",
            "job_id": "12345.gadi-pbs",
            "job_state": "F",
        }

    @pytest.mark.unit
    def test_qstat_full_parses_well_formed_text(self):
        result = Mock(returncode=0, stdout=self.SAMPLE_QSTAT)
        with patch("subprocess.run", return_value=result):
            info = qstat_full("12345.gadi-pbs")
        assert info["job_state"] == "F"
        assert info["Exit_status"] == "271"
        assert info["comment"].startswith("job killed")
        assert info["resources_used.walltime"] == "00:34:18"

    @pytest.mark.unit
    def test_qstat_full_returns_none_on_nonzero_returncode(self):
        result = Mock(returncode=153, stdout="")
        with patch("subprocess.run", return_value=result):
            assert qstat_full("12345.gadi-pbs") is None

    @pytest.mark.unit
    def test_qstat_full_returns_none_on_empty_stdout(self):
        result = Mock(returncode=0, stdout="")
        with patch("subprocess.run", return_value=result):
            assert qstat_full("12345.gadi-pbs") is None

    @pytest.mark.unit
    def test_qstat_full_returns_none_on_timeout(self):
        import subprocess

        with patch(
            "subprocess.run",
            side_effect=subprocess.TimeoutExpired(cmd=["qstat"], timeout=30),
        ):
            assert qstat_full("12345.gadi-pbs") is None

    @pytest.mark.unit
    def test_qstat_full_handles_continuation_lines(self):
        """PBS Pro wraps long values onto continuation lines starting with whitespace."""
        output = (
            "Job Id: 12345.gadi-pbs\n"
            "    comment = job killed: this is a very long comment that\n"
            "\twraps onto a second line because PBS Pro breaks long strings\n"
            "    job_state = F\n"
        )
        result = Mock(returncode=0, stdout=output)
        with patch("subprocess.run", return_value=result):
            info = qstat_full("12345.gadi-pbs")
        assert "wraps onto a second line" in info["comment"]
        assert info["job_state"] == "F"

    @pytest.mark.unit
    def test_qstat_state_handles_none(self):
        assert qstat_state(None) == "gone"

    @pytest.mark.unit
    def test_qstat_state_returns_job_state(self):
        assert qstat_state({"job_state": "R"}) == "R"
        assert qstat_state({"job_state": "F"}) == "F"

    @pytest.mark.unit
    def test_qstat_state_handles_missing_field(self):
        assert qstat_state({"Job_Name": "x"}) == "gone"

    @pytest.mark.unit
    def test_format_pbs_error_with_full_info(self, tmp_path):
        info = {
            "Exit_status": "271",
            "comment": "job killed: memory exceeded",
            "resources_used.mem": "186465316kb",
            "resources_used.walltime": "00:34:18",
        }
        msg = format_pbs_error("Omon.zostoga", "12345.gadi-pbs", info, tmp_path)
        assert "12345.gadi-pbs" in msg
        assert "exit_status=271" in msg
        assert "memory exceeded" in msg
        assert "mem_used=" in msg
        assert "walltime_used=00:34:18" in msg

    @pytest.mark.unit
    def test_format_pbs_error_with_none_info(self, tmp_path):
        msg = format_pbs_error("Omon.zostoga", "12345.gadi-pbs", None, tmp_path)
        assert "vanished" in msg
        assert "12345.gadi-pbs" in msg

    @pytest.mark.unit
    def test_format_pbs_error_includes_err_tail_when_file_exists(self, tmp_path):
        """If the worker's .err file exists, the tail is appended."""
        var_dir = tmp_path / "logs" / "Omon_zostoga"
        var_dir.mkdir(parents=True)
        err_path = var_dir / "cmor_Omon_zostoga.err"
        err_path.write_text("\n".join(f"line {i}" for i in range(1, 25)))

        info = {"Exit_status": "1", "comment": "task failed"}
        msg = format_pbs_error("Omon.zostoga", "12345", info, tmp_path)
        assert "err_tail:" in msg
        # tail -20 returns the last 20 lines
        assert "line 24" in msg
        assert "line 1\n" not in msg  # earliest lines dropped

    @pytest.mark.unit
    def test_format_pbs_error_skips_missing_fields(self, tmp_path):
        """When optional fields are absent, they are simply omitted."""
        info = {"Exit_status": "1"}  # no comment, no resources_used
        msg = format_pbs_error("Amon.tas", "12345", info, tmp_path)
        assert "exit_status=1" in msg
        assert "pbs_comment" not in msg
        assert "mem_used" not in msg
        assert "walltime_used" not in msg

    @pytest.mark.unit
    def test_format_pbs_error_swallows_tail_timeout(self, tmp_path):
        """If `tail` subprocess times out, the error string is still returned,
        just without the err_tail section. The exception must not propagate."""
        import subprocess

        # err file exists so the tail path is entered
        var_dir = tmp_path / "logs" / "Amon_tas"
        var_dir.mkdir(parents=True)
        (var_dir / "cmor_Amon_tas.err").write_text("some error log")

        info = {"Exit_status": "1", "comment": "task failed"}
        with patch(
            "subprocess.run",
            side_effect=subprocess.TimeoutExpired(cmd=["tail"], timeout=10),
        ):
            msg = format_pbs_error("Amon.tas", "12345", info, tmp_path)

        # Other fields still rendered
        assert "exit_status=1" in msg
        assert "task failed" in msg
        # tail content omitted because of timeout
        assert "err_tail" not in msg

    @pytest.mark.unit
    def test_format_pbs_error_swallows_tail_missing_binary(self, tmp_path):
        """If `tail` binary is not on PATH (FileNotFoundError), result is still sane."""
        var_dir = tmp_path / "logs" / "Amon_tas"
        var_dir.mkdir(parents=True)
        (var_dir / "cmor_Amon_tas.err").write_text("some error log")

        info = {"Exit_status": "1"}
        with patch("subprocess.run", side_effect=FileNotFoundError("tail not found")):
            msg = format_pbs_error("Amon.tas", "12345", info, tmp_path)

        assert "exit_status=1" in msg
        assert "err_tail" not in msg


class TestReconcileOne:
    """Unit tests for reconcile_one — the DB write decision logic."""

    @pytest.mark.unit
    def test_exit_zero_with_completed_db_is_noop(self, temp_dir):
        """Worker successfully wrote 'completed'; reconcile does nothing."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.mark_running("Amon.tas", "historical")
            tracker.mark_completed("Amon.tas", "historical")

            info = {"Exit_status": "0", "job_state": "F"}
            reconcile_one(tracker, "Amon.tas", "historical", "12345", info, temp_dir)

            assert tracker.get_status("Amon.tas", "historical") == "completed"
            assert tracker.get_pbs_info("Amon.tas", "historical") == info

    @pytest.mark.unit
    def test_exit_zero_with_stale_running_backfills_completed(self, temp_dir):
        """Worker exited 0 but mark_done failed; reconcile backfills 'completed'."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.mark_running("Amon.tas", "historical")

            info = {"Exit_status": "0", "job_state": "F"}
            reconcile_one(tracker, "Amon.tas", "historical", "12345", info, temp_dir)

            assert tracker.get_status("Amon.tas", "historical") == "completed"

    @pytest.mark.unit
    def test_exit_nonzero_with_running_marks_failed(self, temp_dir):
        """SIGKILL/OOM case: worker died mid-task, DB still 'running'."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Omon.zostoga", "historical")
            tracker.mark_running("Omon.zostoga", "historical")

            info = {"Exit_status": "271", "comment": "job killed: memory exceeded"}
            reconcile_one(
                tracker, "Omon.zostoga", "historical", "12345.gadi-pbs", info, temp_dir
            )

            assert tracker.get_status("Omon.zostoga", "historical") == "failed"
            assert tracker.get_pbs_info("Omon.zostoga", "historical") == info
            # Error message captures the PBS detail
            row = tracker.conn.execute(
                "SELECT error_message FROM cmor_tasks WHERE variable=?",
                ("Omon.zostoga",),
            ).fetchone()
            assert "exit_status=271" in row[0]
            assert "memory exceeded" in row[0]

    @pytest.mark.unit
    def test_failed_terminal_state_is_not_overwritten(self, temp_dir):
        """Once worker has written 'failed', reconcile must not clobber it."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.mark_failed("Amon.tas", "historical", "worker-reported error")

            info = {"Exit_status": "1"}
            reconcile_one(tracker, "Amon.tas", "historical", "12345", info, temp_dir)

            row = tracker.conn.execute(
                "SELECT error_message FROM cmor_tasks WHERE variable=?",
                ("Amon.tas",),
            ).fetchone()
            # Original error survives — reconcile_one bailed out
            assert row[0] == "worker-reported error"

    @pytest.mark.unit
    def test_missing_info_marks_failed_with_vanished_message(self, temp_dir):
        """PBS history purged: info is None → record as failed with 'vanished'."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.mark_running("Amon.tas", "historical")

            reconcile_one(tracker, "Amon.tas", "historical", "12345", None, temp_dir)

            assert tracker.get_status("Amon.tas", "historical") == "failed"
            row = tracker.conn.execute(
                "SELECT error_message FROM cmor_tasks WHERE variable=?",
                ("Amon.tas",),
            ).fetchone()
            assert "vanished" in row[0]

    @pytest.mark.unit
    def test_non_integer_exit_status_treated_as_failure(self, temp_dir):
        """Garbled Exit_status (e.g. PBS bug) is treated as failure, not success."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.mark_running("Amon.tas", "historical")

            info = {"Exit_status": "not-a-number"}
            reconcile_one(tracker, "Amon.tas", "historical", "12345", info, temp_dir)

            assert tracker.get_status("Amon.tas", "historical") == "failed"


class TestCreateMonitorScript:
    """Unit tests for monitor PBS script generation."""

    BASE_CONFIG = {
        "variables": ["Amon.tas"],
        "walltime": "02:00:00",
        "queue": "normal",
        "storage": "gdata/tm70",
        "scheduler_options": "#PBS -P abc",
        "worker_init": "module load python",
    }

    @pytest.mark.unit
    def test_writes_script_with_correct_walltime(self, tmp_path):
        """The rendered script includes the computed monitor walltime."""
        path = create_monitor_script(
            self.BASE_CONFIG,
            tmp_path / "config.yml",
            tmp_path / "db.db",
            tmp_path,
        )
        content = path.read_text()
        # max sub walltime is 2h, so monitor gets 2:30:00
        assert "#PBS -l walltime=02:30:00" in content

    @pytest.mark.unit
    def test_script_executable(self, tmp_path):
        import stat as _stat

        path = create_monitor_script(
            self.BASE_CONFIG,
            tmp_path / "config.yml",
            tmp_path / "db.db",
            tmp_path,
        )
        mode = path.stat().st_mode
        assert mode & _stat.S_IXUSR

    @pytest.mark.unit
    def test_script_exports_required_env_vars(self, tmp_path):
        path = create_monitor_script(
            self.BASE_CONFIG,
            tmp_path / "config.yml",
            tmp_path / "db.db",
            tmp_path,
        )
        content = path.read_text()
        assert "MOPPY_CONFIG_PATH=" in content
        assert "MOPPY_DB_PATH=" in content
        assert "python -m access_moppy.batch_cmoriser --monitor" in content

    @pytest.mark.unit
    def test_script_exports_resume_override(self, tmp_path):
        path = create_monitor_script(
            self.BASE_CONFIG,
            tmp_path / "config.yml",
            tmp_path / "db.db",
            tmp_path,
            resume=True,
        )

        assert "export MOPPY_RESUME=1" in path.read_text()

    @pytest.mark.unit
    def test_script_includes_storage_and_scheduler_options(self, tmp_path):
        path = create_monitor_script(
            self.BASE_CONFIG,
            tmp_path / "config.yml",
            tmp_path / "db.db",
            tmp_path,
        )
        content = path.read_text()
        assert "#PBS -P abc" in content
        assert "#PBS -l storage=gdata/tm70" in content

    @pytest.mark.unit
    def test_script_disables_qc_in_monitor_env(self, tmp_path):
        """The monitor job must never run QC: it is a 1-cpu/4GB polling job,
        while QC loads full output files and scales with batch size."""
        path = create_monitor_script(
            self.BASE_CONFIG,
            tmp_path / "config.yml",
            tmp_path / "db.db",
            tmp_path,
        )
        content = path.read_text()
        assert "export MOPPY_SKIP_QC=1" in content


class TestMonitorLoop:
    """Unit tests for the main poll-and-reconcile loop."""

    @pytest.mark.unit
    def test_loop_exits_when_all_jobs_finished(self, temp_dir, monkeypatch):
        """One sub-job, immediately in F state → loop exits after one iteration."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.mark_running("Amon.tas", "historical")

            job_map = {"12345.gadi-pbs": "Amon.tas"}

            # qstat reports F with exit 0 immediately
            finished_info = {"job_state": "F", "Exit_status": "0"}
            monkeypatch.setattr(
                "access_moppy.batch_cmoriser.qstat_full",
                lambda jid: finished_info,
            )
            monkeypatch.setattr("time.sleep", lambda _: None)

            monitor_loop(tracker, job_map, "historical", temp_dir)

            assert tracker.get_status("Amon.tas", "historical") == "completed"
            assert tracker.get_pbs_info("Amon.tas", "historical") == finished_info

    @pytest.mark.unit
    def test_loop_keeps_polling_while_state_is_running(self, temp_dir, monkeypatch):
        """Jobs in R state stay pending until they transition to F."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.mark_running("Amon.tas", "historical")

            job_map = {"12345.gadi-pbs": "Amon.tas"}

            # First three polls return R, then F (sub-job exits cleanly)
            states = iter(
                [
                    {"job_state": "R"},
                    {"job_state": "R"},
                    {"job_state": "R"},
                    {"job_state": "F", "Exit_status": "0"},
                ]
            )
            monkeypatch.setattr(
                "access_moppy.batch_cmoriser.qstat_full",
                lambda jid: next(states),
            )
            monkeypatch.setattr("time.sleep", lambda _: None)

            monitor_loop(tracker, job_map, "historical", temp_dir)
            assert tracker.get_status("Amon.tas", "historical") == "completed"

    @pytest.mark.unit
    def test_loop_keeps_polling_while_state_is_exiting(
        self, temp_dir, monkeypatch, capsys
    ):
        """PBS E means exiting, so wait for F and report the reconciled outcome."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.hurs", "historical")
            tracker.mark_running("Amon.hurs", "historical")

            states = iter(
                [
                    {"job_state": "E"},
                    {"job_state": "F", "Exit_status": "0"},
                ]
            )
            monkeypatch.setattr(
                "access_moppy.batch_cmoriser.qstat_full",
                lambda jid: next(states),
            )
            monkeypatch.setattr("time.sleep", lambda _: None)

            monitor_loop(
                tracker,
                {"12345.gadi-pbs": "Amon.hurs"},
                "historical",
                temp_dir,
            )

            assert tracker.get_status("Amon.hurs", "historical") == "completed"
            output = capsys.readouterr().out
            assert "status=completed" in output
            assert "pbs_state=F" in output
            assert "exit_status=0" in output

    @pytest.mark.unit
    def test_loop_marks_failed_on_nonzero_exit(self, temp_dir, monkeypatch):
        """SIGKILL/OOM end-to-end: sub-job finishes with exit 271, DB ends 'failed'."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Omon.zostoga", "historical")
            tracker.mark_running("Omon.zostoga", "historical")

            job_map = {"168282805.gadi-pbs": "Omon.zostoga"}

            info = {
                "job_state": "F",
                "Exit_status": "271",
                "comment": "job killed: memory exceeded",
            }
            monkeypatch.setattr(
                "access_moppy.batch_cmoriser.qstat_full", lambda jid: info
            )
            monkeypatch.setattr("time.sleep", lambda _: None)

            monitor_loop(tracker, job_map, "historical", temp_dir)
            assert tracker.get_status("Omon.zostoga", "historical") == "failed"

    @pytest.mark.unit
    def test_loop_treats_sustained_gone_qstat_as_finished(self, temp_dir, monkeypatch):
        """Persistently-gone qstat (history truly purged) is reconciled after
        MONITOR_GONE_CONFIRMATIONS consecutive 'gone' polls."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.mark_running("Amon.tas", "historical")

            job_map = {"12345.gadi-pbs": "Amon.tas"}

            calls = {"n": 0}

            def counting_qstat(jid):
                calls["n"] += 1
                return None

            monkeypatch.setattr(
                "access_moppy.batch_cmoriser.qstat_full", counting_qstat
            )
            monkeypatch.setattr("time.sleep", lambda _: None)

            monitor_loop(tracker, job_map, "historical", temp_dir)
            assert tracker.get_status("Amon.tas", "historical") == "failed"
            # Not reconciled on the first 'gone' — required repeated confirmation.
            assert calls["n"] == MONITOR_GONE_CONFIRMATIONS

    @pytest.mark.unit
    def test_loop_survives_transient_qstat_blip(self, temp_dir, monkeypatch):
        """A single 'gone' poll (transient qstat failure) must NOT abandon a
        still-running sub-job. Reproduces the false-failure incident: the job is
        running, one qstat call returns None, then it recovers and finishes."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tasmax", "historical")
            tracker.mark_running("Amon.tasmax", "historical")

            job_map = {"12345.gadi-pbs": "Amon.tasmax"}

            # R -> transient None -> R -> F(exit 0). The lone None sits below the
            # confirmation threshold and the intervening R resets the counter.
            states = iter(
                [
                    {"job_state": "R"},
                    None,
                    {"job_state": "R"},
                    {"job_state": "F", "Exit_status": "0"},
                ]
            )
            monkeypatch.setattr(
                "access_moppy.batch_cmoriser.qstat_full", lambda jid: next(states)
            )
            monkeypatch.setattr("time.sleep", lambda _: None)

            monitor_loop(tracker, job_map, "historical", temp_dir)
            # The blip was ignored; the job reconciled cleanly when it finished.
            assert tracker.get_status("Amon.tasmax", "historical") == "completed"

    @pytest.mark.unit
    def test_loop_reconciles_remaining_jobs_after_one_db_failure(
        self, temp_dir, monkeypatch, capsys
    ):
        """A DB failure reconciling one sub-job must not abandon the others.

        Reproduces the monitor crash: sqlite3.DatabaseError out of
        reconcile_one used to propagate through the for loop and the while
        loop, leaving every remaining sub-job unrecorded.
        """
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            variables = ["Amon.tas", "Amon.pr", "Amon.psl"]
            for variable in variables:
                tracker.add_task(variable, "historical")
                tracker.mark_running(variable, "historical")

            job_map = {f"{i}.gadi-pbs": v for i, v in enumerate(variables)}

            # `reconcile_one` here is the module-level import, i.e. the real
            # function, which monkeypatching the module attribute does not touch.
            def flaky_reconcile(tracker_, variable, *args, **kwargs):
                if variable == "Amon.tas":
                    raise sqlite3.DatabaseError("database disk image is malformed")
                return reconcile_one(tracker_, variable, *args, **kwargs)

            monkeypatch.setattr(
                "access_moppy.batch_cmoriser.reconcile_one", flaky_reconcile
            )
            monkeypatch.setattr(
                "access_moppy.batch_cmoriser.qstat_full",
                lambda jid: {"job_state": "F", "Exit_status": "0"},
            )
            monkeypatch.setattr("time.sleep", lambda _: None)

            monitor_loop(tracker, job_map, "historical", temp_dir)

            # The two healthy sub-jobs were still reconciled...
            assert tracker.get_status("Amon.pr", "historical") == "completed"
            assert tracker.get_status("Amon.psl", "historical") == "completed"
            # ...and the failure was reported with enough detail to recover it.
            err = capsys.readouterr().err
            assert "Failed to reconcile Amon.tas" in err
            assert "0.gadi-pbs" in err
            assert "exit_status=0" in err

    @pytest.mark.unit
    def test_loop_stops_watching_a_job_it_could_not_reconcile(
        self, temp_dir, monkeypatch
    ):
        """An unreconcilable sub-job is dropped, not retried until walltime.

        A permanently broken DB would otherwise keep the job in `pending` and
        pin the loop for the monitor's whole walltime, so qstat is asserted to
        see it exactly once.
        """
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.mark_running("Amon.tas", "historical")

            job_map = {"12345.gadi-pbs": "Amon.tas"}
            polls = []

            monkeypatch.setattr(
                "access_moppy.batch_cmoriser.reconcile_one",
                Mock(
                    side_effect=sqlite3.DatabaseError(
                        "database disk image is malformed"
                    )
                ),
            )

            def counting_qstat(jid):
                polls.append(jid)
                assert len(polls) < 5, "loop kept polling an unreconcilable job"
                return {"job_state": "F", "Exit_status": "1"}

            monkeypatch.setattr(
                "access_moppy.batch_cmoriser.qstat_full", counting_qstat
            )
            monkeypatch.setattr("time.sleep", lambda _: None)

            monitor_loop(tracker, job_map, "historical", temp_dir)
            assert len(polls) == 1

    @pytest.mark.unit
    def test_loop_ingests_worker_status_files_into_the_database(
        self, temp_dir, monkeypatch
    ):
        """A worker that only writes a status file must still reach the database.

        Workers no longer write cmor_tasks.db -- Lustre's localflock mounts
        give SQLite no cross-node locking -- so the monitor copying their status
        files across is the whole mechanism.
        """
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")

            # Exactly what a worker leaves behind: no database access at all.
            worker = TaskStatusFile(
                variable_dir(temp_dir, "Amon.tas"), "Amon.tas", "historical"
            )
            worker.mark_running()
            worker.set_compliance({"passed": True})
            worker.set_output_summary({"file_count": 3, "total_bytes": 42})
            worker.mark_completed()

            job_map = {"12345.gadi-pbs": "Amon.tas"}
            monkeypatch.setattr(
                "access_moppy.batch_cmoriser.qstat_full",
                lambda jid: {"job_state": "F", "Exit_status": "0"},
            )
            monkeypatch.setattr("time.sleep", lambda _: None)

            monitor_loop(tracker, job_map, "historical", temp_dir)

            assert tracker.get_status("Amon.tas", "historical") == "completed"
            assert tracker.get_compliance("Amon.tas", "historical") == {"passed": True}
            assert tracker.get_output_summary("Amon.tas", "historical") == {
                "file_count": 3,
                "total_bytes": 42,
            }

    @pytest.mark.unit
    def test_ingest_keeps_the_workers_own_timestamps(self, temp_dir, monkeypatch):
        """start_time/end_time must be the worker's, not the monitor's clock.

        The dashboard's throughput estimate averages end_time - start_time, so
        stamping them at ingest time would make every task look instant.
        """
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            var_dir = variable_dir(temp_dir, "Amon.tas")
            var_dir.mkdir(parents=True)
            (var_dir / "status.json").write_text(
                json.dumps(
                    {
                        "status": "completed",
                        "start_time": "2026-05-15 01:00:00",
                        "end_time": "2026-05-15 03:30:00",
                        "updated_at": "2026-05-15 03:30:00",
                    }
                )
            )

            monkeypatch.setattr(
                "access_moppy.batch_cmoriser.qstat_full",
                lambda jid: {"job_state": "F", "Exit_status": "0"},
            )
            monkeypatch.setattr("time.sleep", lambda _: None)
            monitor_loop(tracker, {"1.gadi-pbs": "Amon.tas"}, "historical", temp_dir)

            row = tracker.conn.execute(
                "SELECT start_time, end_time FROM cmor_tasks WHERE variable='Amon.tas'"
            ).fetchone()
            assert row == ("2026-05-15 01:00:00", "2026-05-15 03:30:00")

    @pytest.mark.unit
    def test_ingest_writes_only_when_the_document_changed(self, temp_dir, monkeypatch):
        """An idle poll must cost reads, not writes: 100 sub-jobs poll every 30s."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            worker = TaskStatusFile(
                variable_dir(temp_dir, "Amon.tas"), "Amon.tas", "historical"
            )
            worker.mark_running()

            applied = []
            real_apply = TaskTracker.apply_worker_status

            def counting_apply(self, variable, experiment_id, doc):
                applied.append(variable)
                return real_apply(self, variable, experiment_id, doc)

            seen: dict[str, str] = {}
            with patch.object(TaskTracker, "apply_worker_status", counting_apply):
                for _ in range(3):
                    ingest_status_files(
                        tracker, ["Amon.tas"], "historical", temp_dir, seen
                    )
                assert applied == ["Amon.tas"], "unchanged document was re-applied"

                worker.mark_completed()
                ingest_status_files(tracker, ["Amon.tas"], "historical", temp_dir, seen)
                assert applied == ["Amon.tas", "Amon.tas"]

    @pytest.mark.unit
    def test_ingest_survives_one_unusable_document(self, temp_dir, capsys):
        """One bad status file must not cost every sub-job after it."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            for variable in ("Amon.bad", "Amon.tas"):
                tracker.add_task(variable, "historical")
            bad_dir = variable_dir(temp_dir, "Amon.bad")
            bad_dir.mkdir(parents=True)
            (bad_dir / "status.json").write_text('{"status": "not-a-state"}')
            TaskStatusFile(
                variable_dir(temp_dir, "Amon.tas"), "Amon.tas", "historical"
            ).mark_completed()

            ingest_status_files(
                tracker, ["Amon.bad", "Amon.tas"], "historical", temp_dir, {}
            )

            # The unknown state was ignored, not written (it would violate the
            # status CHECK constraint), and the good one still landed.
            assert tracker.get_status("Amon.bad", "historical") == "pending"
            assert tracker.get_status("Amon.tas", "historical") == "completed"


class TestFinalizeMonitor:
    """Unit tests for finalize_monitor: consistency sweep + sidecar cleanup."""

    @pytest.mark.unit
    def test_finalize_marks_stale_running_as_failed(self, temp_dir):
        """Any 'running' rows at finalize time are corrected to 'failed'."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.mark_running("Amon.tas", "historical")

            config = {"variables": ["Amon.tas"]}
            finalize_monitor(tracker, config, "historical", db_path)

            assert tracker.get_status("Amon.tas", "historical") == "failed"
            row = tracker.conn.execute(
                "SELECT error_message FROM cmor_tasks WHERE variable=?",
                ("Amon.tas",),
            ).fetchone()
            assert "finalize" in row[0]

    @pytest.mark.unit
    def test_finalize_marks_pending_as_failed(self, temp_dir):
        """Variables that never left 'pending' (qsub failed early) are marked failed."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")  # stays pending

            config = {"variables": ["Amon.tas"]}
            finalize_monitor(tracker, config, "historical", db_path)

            assert tracker.get_status("Amon.tas", "historical") == "failed"

    @pytest.mark.unit
    def test_finalize_preserves_completed_and_failed(self, temp_dir):
        """Terminal-state rows are not touched."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.done", "historical")
            tracker.mark_completed("Amon.done", "historical")
            tracker.add_task("Amon.bad", "historical")
            tracker.mark_failed("Amon.bad", "historical", "previously failed")

            config = {"variables": ["Amon.done", "Amon.bad"]}
            finalize_monitor(tracker, config, "historical", db_path)

            assert tracker.get_status("Amon.done", "historical") == "completed"
            # Original error message survives
            row = tracker.conn.execute(
                "SELECT error_message FROM cmor_tasks WHERE variable=?",
                ("Amon.bad",),
            ).fetchone()
            assert row[0] == "previously failed"

    @pytest.mark.unit
    def test_finalize_removes_sidecar_file(self, temp_dir):
        """Sidecar file is deleted on successful finalize."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            sidecar = temp_dir / SIDECAR_FILENAME
            sidecar.write_text("12345.gadi-pbs\n2026-05-15T00:00:00\n")

            finalize_monitor(tracker, {"variables": []}, "historical", db_path)
            assert not sidecar.exists()

    @pytest.mark.unit
    def test_finalize_tolerates_missing_sidecar(self, temp_dir):
        """No exception when sidecar was already deleted (or never created)."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            # No sidecar to begin with — should not raise
            finalize_monitor(tracker, {"variables": []}, "historical", db_path)

    @pytest.mark.unit
    def test_finalize_sweeps_past_a_variable_the_db_cannot_read(self, temp_dir, capsys):
        """A corrupt DB raises only on the damaged rows; the rest still get swept.

        On the real corrupt database from the incident, get_status raised for
        50 of 100 variables and succeeded for the other 50. Without this guard
        the sweep stopped at the first bad row, so nothing after it was
        reclassified and the sidecar was never removed.
        """
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            for variable in ("Amon.bad", "Amon.tas"):
                tracker.add_task(variable, "historical")
                tracker.mark_running(variable, "historical")

            sidecar = temp_dir / SIDECAR_FILENAME
            sidecar.write_text("12345.gadi-pbs\n2026-05-15T00:00:00\n")

            real_get_status = TaskTracker.get_status

            def flaky_get_status(self, variable, experiment_id):
                if variable == "Amon.bad":
                    raise sqlite3.DatabaseError("database disk image is malformed")
                return real_get_status(self, variable, experiment_id)

            config = {"variables": ["Amon.bad", "Amon.tas"]}
            with patch.object(TaskTracker, "get_status", flaky_get_status):
                finalize_monitor(tracker, config, "historical", db_path)

            # The readable row was still reclassified out of 'running'...
            assert tracker.get_status("Amon.tas", "historical") == "failed"
            # ...the sidecar was still removed, unblocking the output directory...
            assert not sidecar.exists()
            # ...and the unreadable row was reported, not silently dropped.
            out = capsys.readouterr()
            assert "could not finalize Amon.bad" in out.err
            assert "unreadable=1" in out.out

    @pytest.mark.unit
    def test_finalize_writes_report_without_qc(self, temp_dir):
        """finalize_monitor must export the report with skip_qc=True.

        Each worker already validated its own output at write time; re-running
        QC over the whole output folder inside the 1-cpu/4GB monitor job
        OOM-killed it on large batches (exit 137 at 4GB with a 39GB output).
        """
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            with patch(
                "access_moppy.batch_cmoriser.write_batch_report",
                return_value=temp_dir / "report.json",
            ) as mock_report:
                finalize_monitor(tracker, {"variables": []}, "historical", db_path)

        mock_report.assert_called_once()
        assert mock_report.call_args.kwargs["skip_qc"] is True

    @pytest.mark.unit
    def test_finalize_creates_ilamb_symlinks_when_enabled(self, temp_dir):
        """ilamb_input_format=True builds <output>/ilamb_input/<var>.nc symlinks."""
        db_path = temp_dir / "test.db"
        # Flat-DRS CMORised output living alongside the db in output_folder.
        tas = temp_dir / "tas_Amon_ACCESS_historical.nc"
        pr = temp_dir / "pr_Amon_ACCESS_historical.nc"
        tas.write_text("x")
        pr.write_text("x")

        with TaskTracker(db_path) as tracker:
            config = {"variables": ["Amon.tas"], "ilamb_input_format": True}
            finalize_monitor(tracker, config, "historical", db_path)

        ilamb_dir = temp_dir / "ilamb_input"
        assert (ilamb_dir / "tas.nc").is_symlink()
        assert (ilamb_dir / "pr.nc").is_symlink()
        assert (ilamb_dir / "tas.nc").resolve() == tas.resolve()
        assert (ilamb_dir / "pr.nc").resolve() == pr.resolve()

    @pytest.mark.unit
    def test_finalize_skips_ilamb_symlinks_when_disabled(self, temp_dir):
        """No ilamb_input directory is created when the flag is unset."""
        db_path = temp_dir / "test.db"
        (temp_dir / "tas_Amon_ACCESS_historical.nc").write_text("x")

        with TaskTracker(db_path) as tracker:
            finalize_monitor(tracker, {"variables": []}, "historical", db_path)

        assert not (temp_dir / "ilamb_input").exists()

    @pytest.mark.unit
    def test_finalize_survives_ilamb_symlink_failure(self, temp_dir):
        """A symlink-build error is swallowed so finalize still completes."""
        db_path = temp_dir / "test.db"
        sidecar = temp_dir / SIDECAR_FILENAME
        sidecar.write_text("12345.gadi-pbs\n2026-05-15T00:00:00\n")

        with TaskTracker(db_path) as tracker:
            config = {"variables": [], "ilamb_input_format": True}
            with patch(
                "access_moppy.utilities.create_ilamb_model_symlinks",
                side_effect=ValueError("multiple files for variable"),
            ):
                # Must not raise despite the symlink builder blowing up.
                finalize_monitor(tracker, config, "historical", db_path)

        # Finalize still ran to completion (sidecar cleanup happened).
        assert not sidecar.exists()


class TestMonitorMain:
    """Unit tests for monitor_main entry point: env validation and submit flow."""

    @pytest.mark.unit
    def test_exits_with_code_2_when_env_missing(self, monkeypatch):
        """monitor_main bails out cleanly if MOPPY_CONFIG_PATH or MOPPY_DB_PATH absent."""
        monkeypatch.delenv("MOPPY_CONFIG_PATH", raising=False)
        monkeypatch.delenv("MOPPY_DB_PATH", raising=False)

        with pytest.raises(SystemExit) as excinfo:
            monitor_main()
        assert excinfo.value.code == 2

    @pytest.mark.unit
    def test_monitor_submits_one_job_per_variable(self, temp_dir, monkeypatch):
        """Each variable in the config gets one qsub call and one pbs_job_id stored."""
        db_path = temp_dir / "test.db"

        # Real DB so we can verify pbs_job_id storage
        tracker = TaskTracker(db_path)
        tracker.add_task("Amon.tas", "historical")
        tracker.add_task("Amon.pr", "historical")
        tracker.conn.close()

        config_path = temp_dir / "config.yml"
        config_path.write_text(
            "experiment_id: historical\n" "variables:\n  - Amon.tas\n  - Amon.pr\n"
        )

        monkeypatch.setenv("MOPPY_CONFIG_PATH", str(config_path))
        monkeypatch.setenv("MOPPY_DB_PATH", str(db_path))
        monkeypatch.setenv("MOPPY_SCRIPT_DIR", str(temp_dir / "scripts"))

        # Mock the script-creation + qsub + qstat layer
        job_ids = iter(["111.gadi-pbs", "222.gadi-pbs"])
        submit_calls = []

        def fake_create_job_script(variable, config, db_path, script_dir):
            return (
                Path(script_dir)
                / variable.replace(".", "_")
                / f"cmor_{variable.replace('.', '_')}.sh"
            )

        def fake_submit_job(path):
            submit_calls.append(path)
            return next(job_ids)

        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.create_job_script", fake_create_job_script
        )
        monkeypatch.setattr("access_moppy.batch_cmoriser.submit_job", fake_submit_job)
        # Sub-jobs immediately finish OK so the loop terminates
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.qstat_full",
            lambda jid: {"job_state": "F", "Exit_status": "0"},
        )
        monkeypatch.setattr("time.sleep", lambda _: None)

        monitor_main()

        # Both variables submitted
        assert len(submit_calls) == 2

        # pbs_job_id stored for each variable
        verify = TaskTracker(db_path)
        assert verify.get_pbs_job_id("Amon.tas", "historical") in (
            "111.gadi-pbs",
            "222.gadi-pbs",
        )
        assert verify.get_pbs_job_id("Amon.pr", "historical") in (
            "111.gadi-pbs",
            "222.gadi-pbs",
        )
        # Both end up completed
        assert verify.get_status("Amon.tas", "historical") == "completed"
        assert verify.get_status("Amon.pr", "historical") == "completed"
        verify.conn.close()

    @pytest.mark.unit
    def test_legacy_table_request_is_still_honoured(self, temp_dir, monkeypatch):
        """A request written by a CLI older than this monitor must not vanish.

        Observed on Gadi: the login node's shared moppy-cmorise still wrote
        monitor_requests rows while the monitor ran from a checkout that only
        read the file queue. The variable neither ran nor reported an error.
        """
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            # Exactly what the old --append-variable path leaves behind.
            tracker.enqueue_monitor_request("Amon.pr", "historical")

        config_path = temp_dir / "config.yml"
        config_path.write_text(
            "experiment_id: historical\nvariables:\n  - Amon.tas\n  - Amon.pr\n"
        )
        monkeypatch.setenv("MOPPY_CONFIG_PATH", str(config_path))
        monkeypatch.setenv("MOPPY_DB_PATH", str(db_path))
        monkeypatch.setenv("MOPPY_SCRIPT_DIR", str(temp_dir / "scripts"))
        monkeypatch.setenv("MOPPY_VARIABLE_FILTER", "Amon.tas")

        submitted = []
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.create_job_script",
            lambda variable, *a, **k: submitted.append(variable) or (temp_dir / "x.sh"),
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.submit_job",
            lambda _p: f"{1000 + len(submitted)}.gadi-pbs",
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.qstat_full",
            lambda jid: {"job_state": "F", "Exit_status": "0"},
        )
        monkeypatch.setattr("time.sleep", lambda _: None)

        monitor_main()

        # Amon.pr reached the queue even though nothing wrote a request file.
        assert submitted == ["Amon.tas", "Amon.pr"]
        with TaskTracker(db_path) as verify:
            assert verify.get_status("Amon.pr", "historical") == "completed"
            # The row is consumed, so a later monitor cannot replay it.
            assert verify.take_monitor_requests("historical") == []

    @pytest.mark.unit
    def test_request_in_both_queues_is_handled_once(self, temp_dir, monkeypatch):
        """A CLI that wrote to both places must not queue the variable twice."""
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.enqueue_monitor_request("Amon.pr", "historical")
        enqueue_monitor_request(db_path.parent, "Amon.pr", "historical")

        config_path = temp_dir / "config.yml"
        config_path.write_text(
            "experiment_id: historical\nvariables:\n  - Amon.tas\n  - Amon.pr\n"
        )
        monkeypatch.setenv("MOPPY_CONFIG_PATH", str(config_path))
        monkeypatch.setenv("MOPPY_DB_PATH", str(db_path))
        monkeypatch.setenv("MOPPY_SCRIPT_DIR", str(temp_dir / "scripts"))
        monkeypatch.setenv("MOPPY_VARIABLE_FILTER", "Amon.tas")

        submitted = []
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.create_job_script",
            lambda variable, *a, **k: submitted.append(variable) or (temp_dir / "x.sh"),
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.submit_job",
            lambda _p: f"{1000 + len(submitted)}.gadi-pbs",
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.qstat_full",
            lambda jid: {"job_state": "F", "Exit_status": "0"},
        )
        monkeypatch.setattr("time.sleep", lambda _: None)

        monitor_main()

        assert submitted.count("Amon.pr") == 1

    @pytest.mark.unit
    def test_stale_status_file_is_cleared_before_resubmitting(
        self, temp_dir, monkeypatch
    ):
        """A rerun must not inherit the previous attempt's terminal status.

        The worker no longer checks is_done against the database, so clearing
        the file here is the only thing keeping a rerun from being ingested as
        the last run's result.
        """
        db_path = temp_dir / "test.db"
        script_dir = temp_dir / "scripts"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")

        # Last run's leftovers: a failure that must not resurface.
        stale = TaskStatusFile(
            variable_dir(script_dir, "Amon.tas"), "Amon.tas", "historical"
        )
        stale.mark_failed("failure from the previous attempt")

        config_path = temp_dir / "config.yml"
        config_path.write_text("experiment_id: historical\nvariables:\n  - Amon.tas\n")
        monkeypatch.setenv("MOPPY_CONFIG_PATH", str(config_path))
        monkeypatch.setenv("MOPPY_DB_PATH", str(db_path))
        monkeypatch.setenv("MOPPY_SCRIPT_DIR", str(script_dir))

        cleared_at_submit = {}

        def fake_submit(path):
            cleared_at_submit["gone"] = read_status(script_dir, "Amon.tas") is None
            return "1.gadi-pbs"

        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.create_job_script",
            lambda *a, **k: temp_dir / "x.sh",
        )
        monkeypatch.setattr("access_moppy.batch_cmoriser.submit_job", fake_submit)
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.qstat_full",
            lambda jid: {"job_state": "F", "Exit_status": "0"},
        )
        monkeypatch.setattr("time.sleep", lambda _: None)

        monitor_main()

        assert cleared_at_submit["gone"], "stale status file survived into the rerun"
        with TaskTracker(db_path) as verify:
            assert verify.get_status("Amon.tas", "historical") == "completed"

    @pytest.mark.unit
    def test_resume_env_overrides_yaml_for_worker(self, temp_dir, monkeypatch):
        db_path = temp_dir / "test.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")

        config_path = temp_dir / "config.yml"
        config_path.write_text(
            "experiment_id: historical\n"
            "variables:\n  - Amon.tas\n"
            "output_folder: /output\n"
            "resume: false\n"
        )
        monkeypatch.setenv("MOPPY_CONFIG_PATH", str(config_path))
        monkeypatch.setenv("MOPPY_DB_PATH", str(db_path))
        monkeypatch.setenv("MOPPY_SCRIPT_DIR", str(temp_dir / "scripts"))
        monkeypatch.setenv("MOPPY_RESUME", "1")
        captured_config = {}

        def fake_create_job_script(variable, config, db_path, script_dir):
            captured_config.update(config)
            return temp_dir / "job.sh"

        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.create_job_script", fake_create_job_script
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.submit_job", lambda _path: "1.gadi-pbs"
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.monitor_loop", lambda *args, **kwargs: None
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.finalize_monitor", lambda *args, **kwargs: None
        )

        monitor_main()

        assert captured_config["resume"] is True

    @pytest.mark.unit
    def test_monitor_rolls_submissions_at_inflight_limit(self, temp_dir, monkeypatch):
        """A completed worker opens one slot for the next queued variable."""
        db_path = temp_dir / "test.db"
        variables = ["Amon.tas", "Amon.pr", "Amon.psl"]
        with TaskTracker(db_path) as tracker:
            for variable in variables:
                tracker.add_task(variable, "historical")

        config_path = temp_dir / "config.yml"
        config_path.write_text(
            "experiment_id: historical\n"
            "max_inflight_jobs: 1\n"
            "variables:\n  - " + "\n  - ".join(variables) + "\n"
        )
        monkeypatch.setenv("MOPPY_CONFIG_PATH", str(config_path))
        monkeypatch.setenv("MOPPY_DB_PATH", str(db_path))
        monkeypatch.setenv("MOPPY_SCRIPT_DIR", str(temp_dir / "scripts"))

        events = []
        job_ids = iter(["111.gadi-pbs", "222.gadi-pbs", "333.gadi-pbs"])
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.create_job_script",
            lambda variable, *args: temp_dir / f"{variable}.sh",
        )

        def submit(path):
            job_id = next(job_ids)
            events.append(("submit", job_id))
            return job_id

        def finish(job_id):
            events.append(("finish", job_id))
            return {"job_state": "F", "Exit_status": "0"}

        monkeypatch.setattr("access_moppy.batch_cmoriser.submit_job", submit)
        monkeypatch.setattr("access_moppy.batch_cmoriser.qstat_full", finish)
        monkeypatch.setattr("time.sleep", lambda _: None)

        monitor_main()

        assert events == [
            ("submit", "111.gadi-pbs"),
            ("finish", "111.gadi-pbs"),
            ("submit", "222.gadi-pbs"),
            ("finish", "222.gadi-pbs"),
            ("submit", "333.gadi-pbs"),
            ("finish", "333.gadi-pbs"),
        ]

    @pytest.mark.unit
    def test_monitor_skips_already_completed(self, temp_dir, monkeypatch):
        """Variables already marked 'completed' are not re-submitted."""
        db_path = temp_dir / "test.db"
        tracker = TaskTracker(db_path)
        tracker.add_task("Amon.tas", "historical")
        tracker.mark_completed("Amon.tas", "historical")
        tracker.add_task("Amon.pr", "historical")
        tracker.conn.close()

        config_path = temp_dir / "config.yml"
        config_path.write_text(
            "experiment_id: historical\nvariables:\n  - Amon.tas\n  - Amon.pr\n"
        )
        monkeypatch.setenv("MOPPY_CONFIG_PATH", str(config_path))
        monkeypatch.setenv("MOPPY_DB_PATH", str(db_path))
        monkeypatch.setenv("MOPPY_SCRIPT_DIR", str(temp_dir / "scripts"))

        submitted = []

        def fake_create_job_script(variable, config, db_path, script_dir):
            return Path(script_dir) / "x.sh"

        def fake_submit_job(path):
            submitted.append(path)
            return "999.gadi-pbs"

        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.create_job_script", fake_create_job_script
        )
        monkeypatch.setattr("access_moppy.batch_cmoriser.submit_job", fake_submit_job)
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.qstat_full",
            lambda jid: {"job_state": "F", "Exit_status": "0"},
        )
        monkeypatch.setattr("time.sleep", lambda _: None)

        monitor_main()

        # Only Amon.pr should have been submitted; Amon.tas was already done
        assert len(submitted) == 1

    @pytest.mark.unit
    def test_monitor_marks_failed_when_create_job_script_raises(
        self, temp_dir, monkeypatch
    ):
        """When create_job_script raises for one variable, monitor marks that
        variable as failed and continues to the next rather than aborting the batch."""
        db_path = temp_dir / "test.db"
        tracker = TaskTracker(db_path)
        tracker.add_task("Amon.broken", "historical")
        tracker.add_task("Amon.ok", "historical")
        tracker.conn.close()

        config_path = temp_dir / "config.yml"
        config_path.write_text(
            "experiment_id: historical\n" "variables:\n  - Amon.broken\n  - Amon.ok\n"
        )
        monkeypatch.setenv("MOPPY_CONFIG_PATH", str(config_path))
        monkeypatch.setenv("MOPPY_DB_PATH", str(db_path))
        monkeypatch.setenv("MOPPY_SCRIPT_DIR", str(temp_dir / "scripts"))

        submitted = []

        def flaky_create_job_script(variable, *args, **kwargs):
            if variable == "Amon.broken":
                raise RuntimeError("jinja template missing")
            return temp_dir / "x.sh"

        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.create_job_script",
            flaky_create_job_script,
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.submit_job",
            lambda p: submitted.append(p) or "999.gadi-pbs",
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.qstat_full",
            lambda jid: {"job_state": "F", "Exit_status": "0"},
        )
        monkeypatch.setattr("time.sleep", lambda _: None)

        monitor_main()

        verify = TaskTracker(db_path)
        # Broken variable: hit the except branch → failed with descriptive message
        assert verify.get_status("Amon.broken", "historical") == "failed"
        row = verify.conn.execute(
            "SELECT error_message FROM cmor_tasks WHERE variable=?",
            ("Amon.broken",),
        ).fetchone()
        assert "failed to create script" in row[0]
        assert "jinja template missing" in row[0]

        # The `continue` after the except let the next variable proceed normally
        assert verify.get_status("Amon.ok", "historical") == "completed"
        assert len(submitted) == 1
        verify.conn.close()

    @pytest.mark.unit
    def test_monitor_marks_failed_when_qsub_returns_none(self, temp_dir, monkeypatch):
        """When submit_job returns None (qsub failed), DB row is set to 'failed'."""
        db_path = temp_dir / "test.db"
        tracker = TaskTracker(db_path)
        tracker.add_task("Amon.tas", "historical")
        tracker.conn.close()

        config_path = temp_dir / "config.yml"
        config_path.write_text("experiment_id: historical\nvariables:\n  - Amon.tas\n")
        monkeypatch.setenv("MOPPY_CONFIG_PATH", str(config_path))
        monkeypatch.setenv("MOPPY_DB_PATH", str(db_path))
        monkeypatch.setenv("MOPPY_SCRIPT_DIR", str(temp_dir / "scripts"))

        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.create_job_script",
            lambda *a, **k: temp_dir / "x.sh",
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.submit_job",
            lambda p: None,  # qsub failed
        )
        monkeypatch.setattr("time.sleep", lambda _: None)

        monitor_main()

        verify = TaskTracker(db_path)
        assert verify.get_status("Amon.tas", "historical") == "failed"
        row = verify.conn.execute(
            "SELECT error_message FROM cmor_tasks WHERE variable=?",
            ("Amon.tas",),
        ).fetchone()
        assert "qsub" in row[0]
        verify.conn.close()

    @pytest.mark.unit
    def test_monitor_respects_variable_filter_env(self, temp_dir, monkeypatch):
        """MOPPY_VARIABLE_FILTER causes the monitor to skip variables not in
        the filter even if they are present in the config and not yet completed."""
        db_path = temp_dir / "test.db"
        tracker = TaskTracker(db_path)
        tracker.add_task("Amon.tas", "historical")
        tracker.add_task("Amon.pr", "historical")
        tracker.conn.close()

        config_path = temp_dir / "config.yml"
        config_path.write_text(
            "experiment_id: historical\nvariables:\n  - Amon.tas\n  - Amon.pr\n"
        )
        monkeypatch.setenv("MOPPY_CONFIG_PATH", str(config_path))
        monkeypatch.setenv("MOPPY_DB_PATH", str(db_path))
        monkeypatch.setenv("MOPPY_SCRIPT_DIR", str(temp_dir / "scripts"))
        monkeypatch.setenv("MOPPY_VARIABLE_FILTER", "Amon.tas")

        submitted_variables = []

        def fake_create_job_script(variable, config, db_path, script_dir):
            return Path(script_dir) / "x.sh"

        def fake_submit_job(path):
            # Infer variable from the call order tracked via submitted_variables
            submitted_variables.append(path)
            return "111.gadi-pbs"

        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.create_job_script",
            lambda var, *a, **kw: submitted_variables.append(var)
            or (Path(temp_dir / "scripts") / "x.sh"),
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.submit_job", lambda p: "111.gadi-pbs"
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.qstat_full",
            lambda jid: {"job_state": "F", "Exit_status": "0"},
        )
        monkeypatch.setattr("time.sleep", lambda _: None)

        monitor_main()

        # Only Amon.tas should have been submitted; Amon.pr was filtered out.
        assert submitted_variables == ["Amon.tas"]


class TestMainDispatch:
    """Tests for the argument-parsing branches at the top of main()."""

    @pytest.mark.unit
    def test_monitor_flag_delegates_to_monitor_main(self, monkeypatch):
        """`moppy-cmorise --monitor` invokes monitor_main and returns without
        running the login-side path (no config file is parsed)."""
        monkeypatch.setattr("sys.argv", ["moppy-cmorise", "--monitor"])

        called = {"monitor_main": 0, "yaml_load": 0}

        def fake_monitor_main():
            called["monitor_main"] += 1

        def fake_yaml_load(*args, **kwargs):
            called["yaml_load"] += 1
            return {}

        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.monitor_main", fake_monitor_main
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.yaml.safe_load", fake_yaml_load
        )

        main()  # should not raise; should not call yaml.safe_load

        assert called["monitor_main"] == 1
        assert called["yaml_load"] == 0  # login-side path never reached

    @pytest.mark.unit
    @pytest.mark.parametrize("flag", ["-h", "--help"])
    def test_help_flag_exits_zero_and_prints_help(self, flag, monkeypatch, capsys):
        """`moppy-cmorise --help` / `-h` prints help and exits 0."""
        monkeypatch.setattr("sys.argv", ["moppy-cmorise", flag])

        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 0
        captured = capsys.readouterr()
        assert "Usage:" in captured.out
        assert "batch_config.yml" in captured.out
        assert "--help" in captured.out

    @pytest.mark.unit
    def test_no_args_exits_with_usage(self, monkeypatch, capsys):
        """`moppy-cmorise` with no arg prints usage to stdout and exits 1."""
        monkeypatch.setattr("sys.argv", ["moppy-cmorise"])

        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 1
        captured = capsys.readouterr()
        assert "Usage:" in captured.out

    @pytest.mark.unit
    def test_too_many_args_exits_with_usage(self, monkeypatch, capsys):
        """Extra positional args trigger the usage error too."""
        monkeypatch.setattr("sys.argv", ["moppy-cmorise", "config.yml", "extra-arg"])

        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 1
        captured = capsys.readouterr()
        assert "Usage:" in captured.out

    @pytest.mark.unit
    def test_nonexistent_config_exits_with_error(self, monkeypatch, tmp_path, capsys):
        """Pointing main() at a missing config file exits 1 with a clear message."""
        missing = tmp_path / "does_not_exist.yml"
        monkeypatch.setattr("sys.argv", ["moppy-cmorise", str(missing)])

        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 1
        captured = capsys.readouterr()
        assert "config file not found" in captured.out
        # Resolved absolute path appears in the error
        assert str(missing) in captured.out

    @pytest.mark.unit
    def test_active_monitor_blocks_second_submission(
        self, tmp_path, monkeypatch, capsys
    ):
        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        config = {
            "experiment_id": "historical",
            "variables": ["Amon.tas", "Amon.pr"],
            "output_folder": str(tmp_path / "output"),
        }
        monkeypatch.setattr("sys.argv", ["moppy-cmorise", str(config_file)])

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch(
                "access_moppy.batch_cmoriser.active_monitor_job_id",
                return_value="42.gadi-pbs",
            ),
            patch("access_moppy.batch_cmoriser.submit_job") as submit,
        ):
            with pytest.raises(SystemExit) as excinfo:
                main()

        assert excinfo.value.code == 1
        assert "--append-variable VARIABLE" in capsys.readouterr().out
        submit.assert_not_called()

    @pytest.mark.unit
    def test_append_variable_queues_request_without_submitting_monitor(
        self, tmp_path, monkeypatch
    ):
        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        output_dir = tmp_path / "output"
        config = {
            "experiment_id": "historical",
            "variables": ["Amon.tas", "Amon.pr"],
            "output_folder": str(output_dir),
        }
        monkeypatch.setattr(
            "sys.argv",
            [
                "moppy-cmorise",
                str(config_file),
                "--append-variable",
                "Amon.pr",
            ],
        )

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch(
                "access_moppy.batch_cmoriser.active_monitor_job_id",
                return_value="42.gadi-pbs",
            ),
            patch("access_moppy.batch_cmoriser.submit_job") as submit,
        ):
            main()

        submit.assert_not_called()
        # The request is a file, not a row: this runs on the login node while a
        # monitor is live, and only the monitor may write the database.
        assert not (output_dir / "cmor_tasks.db").exists()
        assert take_monitor_requests(output_dir, "historical") == ["Amon.pr"]

    @pytest.mark.unit
    def test_monitor_flag_with_extra_args_still_dispatches(self, monkeypatch):
        """The --monitor branch uses `>=2` so extra args (e.g. config_path
        forwarded by the launcher) don't fall into the usage-error path."""
        monkeypatch.setattr(
            "sys.argv", ["moppy-cmorise", "--monitor", "/some/config.yml"]
        )

        called = []
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.monitor_main",
            lambda: called.append("ok"),
        )

        main()
        assert called == ["ok"]

    @pytest.mark.unit
    def test_rerun_variable_resets_completed_task(self, tmp_path, monkeypatch):
        """--rerun-variable resets a completed variable to pending so the
        monitor will resubmit it even though it already succeeded."""
        from access_moppy.tracking import TaskTracker

        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        output_dir = tmp_path / "output"
        config = {
            "experiment_id": "historical",
            "variables": ["Amon.tas", "Amon.pr"],
            "output_folder": str(output_dir),
            "source_id": "ACCESS-ESM1-6",
            "variant_label": "r1i1p1f1",
            "grid_label": "gn",
            "activity_id": "CMIP",
            "input_folder": "/input",
        }

        # Pre-populate DB with both variables completed.
        output_dir.mkdir(parents=True)
        db_path = output_dir / "cmor_tasks.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.add_task("Amon.pr", "historical")
            tracker.mark_completed("Amon.tas", "historical")
            tracker.mark_completed("Amon.pr", "historical")

        monkeypatch.setattr(
            "sys.argv",
            ["moppy-cmorise", str(config_file), "--rerun-variable", "Amon.tas"],
        )

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch("access_moppy.batch_cmoriser.start_dashboard"),
            patch("access_moppy.batch_cmoriser.files"),
            patch(
                "access_moppy.batch_cmoriser.create_monitor_script",
                return_value=tmp_path / "monitor.sh",
            ),
            patch("access_moppy.batch_cmoriser.submit_job", return_value="1.gadi-pbs"),
        ):
            main()

        with TaskTracker(db_path) as tracker:
            assert tracker.get_status("Amon.tas", "historical") == "pending"
            # Amon.pr was not in --rerun-variable; it stays completed.
            assert tracker.get_status("Amon.pr", "historical") == "completed"

    @pytest.mark.unit
    def test_force_resets_all_variables_including_completed(
        self, tmp_path, monkeypatch
    ):
        """--force resets every variable in the config to pending, including
        those that had already completed."""
        from access_moppy.tracking import TaskTracker

        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        output_dir = tmp_path / "output"
        config = {
            "experiment_id": "historical",
            "variables": ["Amon.tas", "Amon.pr", "Amon.huss"],
            "output_folder": str(output_dir),
            "source_id": "ACCESS-ESM1-6",
            "variant_label": "r1i1p1f1",
            "grid_label": "gn",
            "activity_id": "CMIP",
            "input_folder": "/input",
        }

        output_dir.mkdir(parents=True)
        db_path = output_dir / "cmor_tasks.db"
        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.add_task("Amon.pr", "historical")
            tracker.add_task("Amon.huss", "historical")
            tracker.mark_completed("Amon.tas", "historical")
            tracker.mark_failed("Amon.pr", "historical", "some error")
            # Amon.huss stays pending

        monkeypatch.setattr("sys.argv", ["moppy-cmorise", str(config_file), "--force"])

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch("access_moppy.batch_cmoriser.start_dashboard"),
            patch("access_moppy.batch_cmoriser.files"),
            patch(
                "access_moppy.batch_cmoriser.create_monitor_script",
                return_value=tmp_path / "monitor.sh",
            ),
            patch("access_moppy.batch_cmoriser.submit_job", return_value="1.gadi-pbs"),
        ):
            main()

        with TaskTracker(db_path) as tracker:
            for var in ["Amon.tas", "Amon.pr", "Amon.huss"]:
                assert tracker.get_status(var, "historical") == "pending", var

    @pytest.mark.unit
    def test_rerun_variable_unknown_exits_with_error(
        self, tmp_path, monkeypatch, capsys
    ):
        """--rerun-variable with a variable not in the config exits 1 with a
        clear error message before touching the database."""
        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        config = {
            "experiment_id": "historical",
            "variables": ["Amon.tas"],
            "output_folder": str(tmp_path / "output"),
            "source_id": "ACCESS-ESM1-6",
            "variant_label": "r1i1p1f1",
            "grid_label": "gn",
            "activity_id": "CMIP",
            "input_folder": "/input",
        }

        monkeypatch.setattr(
            "sys.argv",
            ["moppy-cmorise", str(config_file), "--rerun-variable", "Amon.typo"],
        )

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
        ):
            with pytest.raises(SystemExit) as excinfo:
                main()

        assert excinfo.value.code == 1
        captured = capsys.readouterr()
        assert "Amon.typo" in captured.out
        assert "not in the config" in captured.out

    @pytest.mark.unit
    def test_variable_limits_db_to_subset(self, tmp_path, monkeypatch):
        """--variable only inserts the specified variables into the DB;
        other variables in the config are not added."""
        from access_moppy.tracking import TaskTracker

        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        output_dir = tmp_path / "output"
        config = {
            "experiment_id": "historical",
            "variables": ["Amon.tas", "Amon.pr", "Amon.huss"],
            "output_folder": str(output_dir),
            "source_id": "ACCESS-ESM1-6",
            "variant_label": "r1i1p1f1",
            "grid_label": "gn",
            "activity_id": "CMIP",
            "input_folder": "/input",
        }
        output_dir.mkdir(parents=True)
        db_path = output_dir / "cmor_tasks.db"

        monkeypatch.setattr(
            "sys.argv",
            ["moppy-cmorise", str(config_file), "--variable", "Amon.tas"],
        )

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch("access_moppy.batch_cmoriser.start_dashboard"),
            patch("access_moppy.batch_cmoriser.files"),
            patch(
                "access_moppy.batch_cmoriser.create_monitor_script",
                return_value=tmp_path / "monitor.sh",
            ),
            patch("access_moppy.batch_cmoriser.submit_job", return_value="1.gadi-pbs"),
        ):
            main()

        with TaskTracker(db_path) as tracker:
            assert tracker.get_status("Amon.tas", "historical") == "pending"
            # Variables not in --variable were not inserted.
            assert tracker.get_status("Amon.pr", "historical") is None
            assert tracker.get_status("Amon.huss", "historical") is None

    @pytest.mark.unit
    def test_variable_passes_filter_to_create_monitor_script(
        self, tmp_path, monkeypatch
    ):
        """--variable passes the variable_filter kwarg to create_monitor_script
        so the monitor PBS job has MOPPY_VARIABLE_FILTER set."""
        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        output_dir = tmp_path / "output"
        config = {
            "experiment_id": "historical",
            "variables": ["Amon.tas", "Amon.pr"],
            "output_folder": str(output_dir),
            "source_id": "ACCESS-ESM1-6",
            "variant_label": "r1i1p1f1",
            "grid_label": "gn",
            "activity_id": "CMIP",
            "input_folder": "/input",
        }
        output_dir.mkdir(parents=True)

        captured_kwargs = {}

        def fake_create_monitor_script(*args, **kwargs):
            captured_kwargs.update(kwargs)
            return tmp_path / "monitor.sh"

        monkeypatch.setattr(
            "sys.argv",
            ["moppy-cmorise", str(config_file), "--variable", "Amon.tas"],
        )

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch("access_moppy.batch_cmoriser.start_dashboard"),
            patch("access_moppy.batch_cmoriser.files"),
            patch(
                "access_moppy.batch_cmoriser.create_monitor_script",
                side_effect=fake_create_monitor_script,
            ),
            patch("access_moppy.batch_cmoriser.submit_job", return_value="1.gadi-pbs"),
        ):
            main()

        assert captured_kwargs.get("variable_filter") == ["Amon.tas"]

    @pytest.mark.unit
    def test_resume_passes_override_to_create_monitor_script(
        self, tmp_path, monkeypatch
    ):
        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        output_dir = tmp_path / "output"
        config = {
            "experiment_id": "historical",
            "variables": ["Amon.tas"],
            "output_folder": str(output_dir),
        }
        captured_kwargs = {}

        def fake_create_monitor_script(*args, **kwargs):
            captured_kwargs.update(kwargs)
            return tmp_path / "monitor.sh"

        monkeypatch.setattr("sys.argv", ["moppy-cmorise", str(config_file), "--resume"])
        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch("access_moppy.batch_cmoriser.start_dashboard"),
            patch("access_moppy.batch_cmoriser.files"),
            patch(
                "access_moppy.batch_cmoriser.create_monitor_script",
                side_effect=fake_create_monitor_script,
            ),
            patch("access_moppy.batch_cmoriser.submit_job", return_value="1.gadi-pbs"),
        ):
            main()

        assert captured_kwargs["resume"] is True

    @pytest.mark.unit
    def test_variable_unknown_exits_with_error(self, tmp_path, monkeypatch, capsys):
        """--variable with a name not in the config exits 1 with a clear error
        message and does not touch the database."""
        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        config = {
            "experiment_id": "historical",
            "variables": ["Amon.tas"],
            "output_folder": str(tmp_path / "output"),
            "source_id": "ACCESS-ESM1-6",
            "variant_label": "r1i1p1f1",
            "grid_label": "gn",
            "activity_id": "CMIP",
            "input_folder": "/input",
        }

        monkeypatch.setattr(
            "sys.argv",
            ["moppy-cmorise", str(config_file), "--variable", "Amon.typo"],
        )

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
        ):
            with pytest.raises(SystemExit) as excinfo:
                main()

        assert excinfo.value.code == 1
        captured = capsys.readouterr()
        assert "Amon.typo" in captured.out
        assert "not in the config" in captured.out

    @pytest.mark.unit
    def test_variable_with_force_resets_only_subset(self, tmp_path, monkeypatch):
        """--variable combined with --force resets only the filtered subset,
        not all variables in the config."""
        from access_moppy.tracking import TaskTracker

        config_file = tmp_path / "config.yml"
        config_file.write_text("")
        output_dir = tmp_path / "output"
        config = {
            "experiment_id": "historical",
            "variables": ["Amon.tas", "Amon.pr"],
            "output_folder": str(output_dir),
            "source_id": "ACCESS-ESM1-6",
            "variant_label": "r1i1p1f1",
            "grid_label": "gn",
            "activity_id": "CMIP",
            "input_folder": "/input",
        }
        output_dir.mkdir(parents=True)
        db_path = output_dir / "cmor_tasks.db"

        with TaskTracker(db_path) as tracker:
            tracker.add_task("Amon.tas", "historical")
            tracker.add_task("Amon.pr", "historical")
            tracker.mark_completed("Amon.tas", "historical")
            tracker.mark_completed("Amon.pr", "historical")

        monkeypatch.setattr(
            "sys.argv",
            ["moppy-cmorise", str(config_file), "--variable", "Amon.tas", "--force"],
        )

        with (
            patch("access_moppy.batch_cmoriser.yaml.safe_load", return_value=config),
            patch("access_moppy.batch_cmoriser.start_dashboard"),
            patch("access_moppy.batch_cmoriser.files"),
            patch(
                "access_moppy.batch_cmoriser.create_monitor_script",
                return_value=tmp_path / "monitor.sh",
            ),
            patch("access_moppy.batch_cmoriser.submit_job", return_value="1.gadi-pbs"),
        ):
            main()

        with TaskTracker(db_path) as tracker:
            # --variable Amon.tas --force: only Amon.tas is reset.
            assert tracker.get_status("Amon.tas", "historical") == "pending"
            # Amon.pr was not in --variable; it is untouched.
            assert tracker.get_status("Amon.pr", "historical") == "completed"


class TestMonitorShutdownHandler:
    """Tests for the SIGTERM handler registered inside monitor_main.

    The handler is a closure over (tracker, job_map, experiment_id) defined
    locally; we capture it by mocking signal.signal and then invoke it
    directly to verify behavior, which is the only way to exercise the
    handler without sending real signals.
    """

    @staticmethod
    def _setup_monitor(temp_dir, monkeypatch, variables, completed=()):
        """Common scaffolding: prime DB + config + mocks, return (db_path, captured)."""
        db_path = temp_dir / "test.db"
        tracker = TaskTracker(db_path)
        for var in variables:
            tracker.add_task(var, "historical")
        for var in completed:
            tracker.mark_completed(var, "historical")
        tracker.conn.close()

        config_path = temp_dir / "config.yml"
        var_lines = "\n".join(f"  - {v}" for v in variables)
        config_path.write_text(f"experiment_id: historical\nvariables:\n{var_lines}\n")
        monkeypatch.setenv("MOPPY_CONFIG_PATH", str(config_path))
        monkeypatch.setenv("MOPPY_DB_PATH", str(db_path))
        monkeypatch.setenv("MOPPY_SCRIPT_DIR", str(temp_dir / "scripts"))

        # Submit returns deterministic per-variable job IDs
        ids = iter(f"{1000 + i}.gadi-pbs" for i in range(len(variables)))
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.create_job_script",
            lambda *a, **k: temp_dir / "x.sh",
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.submit_job", lambda p: next(ids)
        )

        # Capture the signal handler instead of actually registering it
        captured = {}
        monkeypatch.setattr(
            "signal.signal", lambda sig, handler: captured.update({sig: handler})
        )
        return db_path, captured

    @pytest.mark.unit
    def test_handler_marks_running_subs_as_failed(self, temp_dir, monkeypatch):
        """SIGTERM mid-batch: any sub still in 'running' state gets marked failed."""
        import signal as _signal

        db_path, captured = self._setup_monitor(
            temp_dir, monkeypatch, variables=["Amon.tas", "Amon.pr"]
        )

        # Fire SIGTERM as soon as the monitor loop is reached
        def fake_loop(*_args, **_kwargs):
            captured[_signal.SIGTERM](_signal.SIGTERM, None)

        monkeypatch.setattr("access_moppy.batch_cmoriser.monitor_loop", fake_loop)

        with pytest.raises(SystemExit) as excinfo:
            monitor_main()
        assert excinfo.value.code == 143  # 128 + SIGTERM

        verify = TaskTracker(db_path)
        assert verify.get_status("Amon.tas", "historical") == "failed"
        assert verify.get_status("Amon.pr", "historical") == "failed"
        verify.conn.close()

    @pytest.mark.unit
    def test_handler_error_message_includes_signal_and_job_id(
        self, temp_dir, monkeypatch
    ):
        """Error message records both the signal number and the PBS job id."""
        import signal as _signal

        db_path, captured = self._setup_monitor(
            temp_dir, monkeypatch, variables=["Amon.tas"]
        )

        def fake_loop(*_args, **_kwargs):
            captured[_signal.SIGTERM](_signal.SIGTERM, None)

        monkeypatch.setattr("access_moppy.batch_cmoriser.monitor_loop", fake_loop)

        with pytest.raises(SystemExit):
            monitor_main()

        verify = TaskTracker(db_path)
        row = verify.conn.execute(
            "SELECT error_message FROM cmor_tasks WHERE variable='Amon.tas'"
        ).fetchone()
        assert "monitor terminated" in row[0]
        assert f"sig={int(_signal.SIGTERM)}" in row[0]
        assert "1000.gadi-pbs" in row[0]  # first submit id from _setup_monitor
        verify.conn.close()

    @pytest.mark.unit
    def test_handler_does_not_overwrite_completed(self, temp_dir, monkeypatch):
        """A sub that finished cleanly before SIGTERM must keep its 'completed' state."""
        import signal as _signal

        db_path, captured = self._setup_monitor(
            temp_dir,
            monkeypatch,
            variables=["Amon.tas", "Amon.done"],
            completed=["Amon.done"],
        )

        def fake_loop(*_args, **_kwargs):
            captured[_signal.SIGTERM](_signal.SIGTERM, None)

        monkeypatch.setattr("access_moppy.batch_cmoriser.monitor_loop", fake_loop)

        with pytest.raises(SystemExit):
            monitor_main()

        verify = TaskTracker(db_path)
        assert verify.get_status("Amon.done", "historical") == "completed"
        assert verify.get_status("Amon.tas", "historical") == "failed"
        verify.conn.close()

    @pytest.mark.unit
    def test_handler_tolerates_db_errors(self, temp_dir, monkeypatch):
        """If mark_failed inside the handler raises, the handler still calls
        sys.exit(143) — DB hiccups must not block PBS termination."""
        import signal as _signal

        db_path, captured = self._setup_monitor(
            temp_dir, monkeypatch, variables=["Amon.tas"]
        )

        def fake_loop(*_args, **_kwargs):
            # Break mark_failed (the exact failure point inside the handler)
            with patch.object(
                TaskTracker,
                "mark_failed",
                side_effect=RuntimeError("DB unavailable"),
            ):
                captured[_signal.SIGTERM](_signal.SIGTERM, None)

        monkeypatch.setattr("access_moppy.batch_cmoriser.monitor_loop", fake_loop)

        with pytest.raises(SystemExit) as excinfo:
            monitor_main()
        assert excinfo.value.code == 143

    @pytest.mark.unit
    def test_finalize_still_runs_when_monitor_loop_raises(self, temp_dir, monkeypatch):
        """An exception out of monitor_loop must not skip the finalize sweep.

        Reproduces the incident: sqlite3.DatabaseError propagated out of
        monitor_loop, finalize_monitor sat after it in the try body and never
        ran, so 99 sub-jobs stayed 'running' and the sidecar was left behind.
        """
        db_path, _captured = self._setup_monitor(
            temp_dir, monkeypatch, variables=["Amon.tas", "Amon.pr"]
        )
        sidecar = db_path.parent / SIDECAR_FILENAME
        sidecar.write_text("12345.gadi-pbs\n2026-05-15T00:00:00\n")

        def exploding_loop(tracker, *_args, **_kwargs):
            tracker.mark_running("Amon.tas", "historical")
            tracker.mark_running("Amon.pr", "historical")
            raise sqlite3.DatabaseError("database disk image is malformed")

        monkeypatch.setattr("access_moppy.batch_cmoriser.monitor_loop", exploding_loop)

        # The original error still surfaces so PBS records a failed monitor.
        with pytest.raises(sqlite3.DatabaseError):
            monitor_main()

        with TaskTracker(db_path) as verify:
            assert verify.get_status("Amon.tas", "historical") == "failed"
            assert verify.get_status("Amon.pr", "historical") == "failed"
        assert not sidecar.exists()

    @pytest.mark.unit
    def test_finalize_failure_does_not_mask_the_original_error(
        self, temp_dir, monkeypatch, capsys
    ):
        """If finalize itself dies, the exception that killed the loop wins."""
        _db_path, _captured = self._setup_monitor(
            temp_dir, monkeypatch, variables=["Amon.tas"]
        )

        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.monitor_loop",
            Mock(side_effect=sqlite3.DatabaseError("database disk image is malformed")),
        )
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.finalize_monitor",
            Mock(side_effect=RuntimeError("finalize blew up too")),
        )

        with pytest.raises(sqlite3.DatabaseError, match="malformed"):
            monitor_main()
        assert "monitor finalize failed" in capsys.readouterr().err

    @pytest.mark.unit
    def test_handler_registered_for_sigterm(self, temp_dir, monkeypatch):
        """Sanity: monitor_main must register a SIGTERM handler before looping."""
        import signal as _signal

        _, captured = self._setup_monitor(temp_dir, monkeypatch, variables=["Amon.tas"])

        # Make the loop a no-op so monitor_main exits normally
        monkeypatch.setattr(
            "access_moppy.batch_cmoriser.monitor_loop", lambda *a, **k: None
        )

        monitor_main()

        assert _signal.SIGTERM in captured
        assert callable(captured[_signal.SIGTERM])


class TestGeneratedScriptCmip7:
    """The generated worker script must translate CMIP7 names for file discovery."""

    PARENT_INFO = {"parent_source_id": "ACCESS-ESM1-6", "parent_mip_era": "CMIP7"}

    @staticmethod
    def _run_generated_main(
        variable,
        cmip_version,
        tmp_path,
        monkeypatch,
        config=None,
        discover_error=None,
        discover_result=None,
    ):
        """Render the real template for *variable* and run its main() with stubs.

        Returns the (discover_files, ACCESS_ESM_CMORiser) mocks, the status
        document the worker wrote, and the dask sizing mock.
        """
        config = config or {"experiment_id": "historical"}
        create_job_script(variable, config, "/db/path", tmp_path)
        script = (
            tmp_path
            / "logs"
            / variable.replace(".", "_")
            / f"cmor_{variable.replace('.', '_')}.py"
        )

        for name, value in {
            "VARIABLE": variable,
            "EXPERIMENT_ID": "historical",
            "SOURCE_ID": "ACCESS-ESM1-6",
            "VARIANT_LABEL": "r1i1p1f1",
            "GRID_LABEL": "gn",
            "ACTIVITY_ID": "CMIP",
            "INPUT_FOLDER": str(tmp_path),
            "OUTPUT_FOLDER": str(tmp_path),
            "CMIP_VERSION": cmip_version,
            "MODEL_ID": "ACCESS-ESM1-6",
        }.items():
            monkeypatch.setenv(name, value)

        mock_discover = Mock(
            return_value=[Path("input.nc")]
            if discover_result is None
            else discover_result
        )
        if discover_error is not None:
            mock_discover.side_effect = discover_error
        mock_cmoriser = Mock()
        # The real sizer always returns the worker layout; the script sizes the
        # background cmip7repack runs from it.
        mock_recommend_dask_config = Mock(
            return_value={"n_workers": 1, "threads_per_worker": 1}
        )
        # register_plugin returns {worker address: {"status": ...}}; the worker
        # script counts the "OK" entries to report how many workers hold the
        # netCDF anchor.
        mock_client = Mock()
        mock_client.register_plugin.return_value = {"tcp://worker": {"status": "OK"}}
        # The stub CMORisers publish nothing, so neither does the shared queue.
        mock_publisher = Mock(written_files=[], output_summaries=[])

        with (
            patch("access_moppy.file_discovery.discover_files", mock_discover),
            patch("access_moppy.ACCESS_ESM_CMORiser", mock_cmoriser),
            patch(
                "access_moppy.base.SharedRepackPublisher",
                Mock(return_value=mock_publisher),
            ),
            patch(
                "access_moppy.executors.dask_config.recommend_dask_config",
                mock_recommend_dask_config,
            ),
            patch("dask.distributed.Client", Mock(return_value=mock_client)),
        ):
            namespace = {"__name__": "generated"}
            exec(compile(script.read_text(), str(script), "exec"), namespace)
            if discover_error is not None:
                with pytest.raises(SystemExit):
                    namespace["main"]()
            else:
                namespace["main"]()

            return (
                mock_discover,
                mock_cmoriser,
                read_status(tmp_path, variable),
                mock_recommend_dask_config,
            )

    @pytest.mark.unit
    def test_cmip7_name_is_translated_for_discovery(self, tmp_path, monkeypatch):
        """A CMIP7 branded name reaches discover_files as its CMIP6 equivalent."""
        discover, cmoriser, _, _ = self._run_generated_main(
            "atmos.tas.tavg-h2m-hxy-u.mon.glb", "CMIP7", tmp_path, monkeypatch
        )

        assert discover.call_args.args[1] == "Amon.tas"
        assert discover.call_args.kwargs["cmip_version"] == "CMIP7"
        # The CMORiser still needs the CMIP7 name for DRS / branding metadata.
        assert (
            cmoriser.call_args.kwargs["compound_name"]
            == "atmos.tas.tavg-h2m-hxy-u.mon.glb"
        )

    @pytest.mark.unit
    def test_self_contained_variable_skips_discovery(self, tmp_path, monkeypatch):
        """areacella is computed from the grid: discovering files for it is pointless.

        Its mapping declares an internal calculation, so the worker must not call
        discover_files at all, and must hand the CMORiser no input paths.
        """
        discover, cmoriser, _, _ = self._run_generated_main(
            "atmos.areacella.ti-u-hxy-u.fx.glb", "CMIP7", tmp_path, monkeypatch
        )

        discover.assert_not_called()
        assert cmoriser.call_args.kwargs["input_data"] is None

    @pytest.mark.unit
    def test_bundled_resource_variable_skips_discovery(self, tmp_path, monkeypatch):
        """areacello reads a bundled resource: model_variables is [] by design."""
        discover, cmoriser, _, _ = self._run_generated_main(
            "ocean.areacello.ti-u-hxy-u.fx.glb", "CMIP7", tmp_path, monkeypatch
        )

        discover.assert_not_called()
        assert cmoriser.call_args.kwargs["input_data"] is None

    @pytest.mark.unit
    def test_cmip6_name_is_passed_through(self, tmp_path, monkeypatch):
        """CMIP6 runs are unaffected: the compound name is used as-is."""
        discover, cmoriser, _, _ = self._run_generated_main(
            "Amon.tas", "CMIP6", tmp_path, monkeypatch
        )

        assert discover.call_args.args[1] == "Amon.tas"
        assert cmoriser.call_args.kwargs["compound_name"] == "Amon.tas"

    @pytest.mark.unit
    def test_parent_info_reaches_the_cmoriser(self, tmp_path, monkeypatch):
        """parent_info from the batch config must not be dropped on the way through."""
        config = {"experiment_id": "historical", "parent_info": self.PARENT_INFO}
        _, cmoriser, _, _ = self._run_generated_main(
            "Amon.tas", "CMIP7", tmp_path, monkeypatch, config=config
        )

        assert cmoriser.call_args.kwargs["parent_info"] == self.PARENT_INFO

    @pytest.mark.unit
    def test_parent_info_absent_falls_back_to_defaults(self, tmp_path, monkeypatch):
        """With no parent_info in the config the CMORiser applies its own defaults."""
        _, cmoriser, _, _ = self._run_generated_main(
            "Amon.tas", "CMIP6", tmp_path, monkeypatch
        )

        assert cmoriser.call_args.kwargs["parent_info"] is None

    @pytest.mark.unit
    def test_write_memory_settings_reach_sizer_and_cmoriser(
        self, tmp_path, monkeypatch
    ):
        config = {
            "experiment_id": "historical",
            "enable_chunking": True,
            "chunk_size_mb": 8,
            "max_chunk_size_mb": 64,
            "write_prefetch": 7,
        }

        _, cmoriser, _, recommend_dask_config = self._run_generated_main(
            "Amon.tas", "CMIP6", tmp_path, monkeypatch, config=config
        )

        sizing_kwargs = recommend_dask_config.call_args.kwargs
        assert sizing_kwargs == {
            "enable_chunking": True,
            "max_chunk_size_mb": 64,
            "write_prefetch": 7,
            "self_contained": False,
            "n_files_per_partition": 1,
            "source_partition_years": None,
            "n_partitions": 1,
            "recreate_every": None,
            "qc_plots": False,
        }
        assert cmoriser.call_args.kwargs["enable_chunking"] is True
        assert cmoriser.call_args.kwargs["chunk_size_mb"] == 8
        assert cmoriser.call_args.kwargs["max_chunk_size_mb"] == 64
        assert cmoriser.call_args.kwargs["write_prefetch"] == 7

    @pytest.mark.unit
    def test_source_partition_scale_reaches_the_sizer(self, tmp_path, monkeypatch):
        """Sizing is told one partition's file count, not the whole run's.

        Each source partition builds and tears down its own graph, so worker
        memory follows the largest partition. Passing the run total would size
        every long run as if it held every file at once.
        """
        config = {"experiment_id": "historical", "source_partition_years": 10}
        files = [
            Path(f"/in/aiihca.pa-{year}{month:02d}_mon.nc")
            for year in range(1850, 1872)
            for month in range(1, 13)
        ]

        _, _, _, recommend_dask_config = self._run_generated_main(
            "Amon.tas",
            "CMIP6",
            tmp_path,
            monkeypatch,
            config=config,
            discover_result=files,
        )

        # 22 years of monthly files partition into 120 + 120 + 24.
        assert len(files) == 264
        sizing_kwargs = recommend_dask_config.call_args.kwargs
        assert sizing_kwargs["n_files_per_partition"] == 120
        # ...and how many partitions each worker lives through: three, with
        # the cluster recreated every 8 by default.
        assert sizing_kwargs["source_partition_years"] == 10
        assert sizing_kwargs["n_partitions"] == 3
        assert sizing_kwargs["recreate_every"] == 8

    @pytest.mark.unit
    def test_file_patterns_glob_results_are_sorted(self, tmp_path, monkeypatch):
        """glob.glob's result order is filesystem-dependent (readdir order),
        not alphabetical/chronological. The worker-memory probe reads
        input_files[0] to size the job, and the auto-discovery path already
        sorts its result -- so the file_patterns override path must too, or
        an otherwise-identical job could get a different (and non-reproducible)
        sizing tier purely from directory-listing order.
        """
        config = {
            "experiment_id": "historical",
            "file_patterns": {"Amon.tas": "tas_*.nc"},
        }
        unsorted_paths = [
            str(tmp_path / "tas_1990.nc"),
            str(tmp_path / "tas_1850.nc"),
            str(tmp_path / "tas_1920.nc"),
        ]

        with patch("glob.glob", return_value=unsorted_paths):
            _, cmoriser, _, _ = self._run_generated_main(
                "Amon.tas", "CMIP6", tmp_path, monkeypatch, config=config
            )

        assert cmoriser.call_args.kwargs["input_data"] == sorted(unsorted_paths)

    @pytest.mark.unit
    def test_discovery_failure_is_recorded_in_the_status_file(
        self, tmp_path, monkeypatch
    ):
        """A file-discovery failure must reach the status file, not be swallowed.

        The worker no longer writes the database at all, so its status file is
        the only channel this failure has back to the monitor.
        """
        from access_moppy.file_discovery import FileDiscoveryError

        _, _, status, _ = self._run_generated_main(
            "Amon.tas",
            "CMIP6",
            tmp_path,
            monkeypatch,
            discover_error=FileDiscoveryError("no pattern for frequency 'fx'"),
        )

        assert status is not None
        assert status["status"] == "failed"
        assert "no pattern for frequency" in status["error_message"]
        assert status["end_time"] is not None
