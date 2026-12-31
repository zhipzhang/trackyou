API Reference
=============

Core Tracking
-------------

.. autoclass:: trackyou.Tracker
   :members:
   :undoc-members:

.. autoclass:: trackyou.Step
   :members:
   :undoc-members:

.. autofunction:: trackyou.track

.. autofunction:: trackyou.current_tracker

Data Models & Manifests
-----------------------

.. autoclass:: trackyou.Manifest
   :members:
   :undoc-members:

.. autoclass:: trackyou.StepRecord
   :members:
   :undoc-members:

.. autoclass:: trackyou.CommandRecord
   :members:
   :undoc-members:

.. autoclass:: trackyou.ReuseDecision
   :members:
   :undoc-members:

.. autoclass:: trackyou.StepSpec
   :members:
   :undoc-members:

File Fingerprinting & Specifications
------------------------------------

.. autoclass:: trackyou.FileSpec
   :members:
   :undoc-members:

.. autoclass:: trackyou.FileRecord
   :members:
   :undoc-members:

.. autofunction:: trackyou.compute_sha256

.. autofunction:: trackyou.find_stale_steps

Parallel Workers & Subprocess Helpers
-------------------------------------

.. autoclass:: trackyou.ParallelPool
   :members:
   :undoc-members:

.. autofunction:: trackyou.run_isolated_step

.. autofunction:: trackyou.format_shell_command

Path, Sanitization, Code Hashing & I/O Utilities
------------------------------------------------

.. autofunction:: trackyou.normalize_lexical_path
.. autofunction:: trackyou.workspace_relative_path
.. autofunction:: trackyou.resolve_workspace_path
.. autofunction:: trackyou.is_nonempty_file
.. autofunction:: trackyou.sanitize_params
.. autofunction:: trackyou.sanitize_value
.. autofunction:: trackyou.diff_params
.. autofunction:: trackyou.callable_qualname
.. autofunction:: trackyou.compute_function_code_hash
.. autofunction:: trackyou.atomic_write_json
.. autofunction:: trackyou.atomic_write_text
.. autofunction:: trackyou.read_json
.. autofunction:: trackyou.exclusive_lock
.. autofunction:: trackyou.utc_now_iso

Exceptions
----------

.. autoexception:: trackyou.TrackyouError
.. autoexception:: trackyou.ManifestError
.. autoexception:: trackyou.SchemaVersionError
.. autoexception:: trackyou.ManifestMismatchError
.. autoexception:: trackyou.ManifestCorruptError
.. autoexception:: trackyou.ManifestNotReadyError
.. autoexception:: trackyou.LockContentionError
.. autoexception:: trackyou.DependencyError
.. autoexception:: trackyou.OutputValidationError
.. autoexception:: trackyou.InputMutationError
.. autoexception:: trackyou.CommandExecutionError
