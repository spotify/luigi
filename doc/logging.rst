Configure logging
-----------------


Config options:
~~~~~~~~~~~~~~~

Some config options for config [core] section

log_level
    The default log level to use when no logging_conf_file is set. Must be
    a valid name of a `Python log level
    <https://docs.python.org/3/library/logging.html#logging-levels>`_.
    Default is ``DEBUG``.
logging_conf_file
      Location of the logging configuration file.
logging_conf_defaults
    A mapping of interpolation defaults for the logging configuration file.
    Defaults to an empty mapping and applies only to ``logging_conf_file``,
    not to the TOML ``[logging]`` section.
no_configure_logging
    If true, logging is not configured. Defaults to false.


Using interpolation defaults
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

For example, a Python logging configuration file can contain::

    [handler_fileHandler]
    class=FileHandler
    level=INFO
    formatter=fileFormatter
    args=('%(logfilename)s',)

Supply the filename in Luigi's INI configuration::

    [core]
    logging_conf_file = /path/to/logging.cfg
    logging_conf_defaults = {"logfilename": "/var/log/luigi.log"}

The equivalent TOML configuration is:

.. code-block:: toml

    [core]
    logging_conf_file = "/path/to/logging.cfg"
    logging_conf_defaults = { logfilename = "/var/log/luigi.log" }

Both the scheduler daemon and worker use these settings. A worker can
override the defaults at launch:

.. code-block:: console

    $ luigi --module my_tasks MyTask --logging-conf-file /path/to/logging.cfg --logging-conf-defaults '{"logfilename": "/tmp/worker.log"}'

When running programmatically, supply the mapping to ``luigi.build``:

.. code-block:: python

    luigi.build([MyTask()], logging_conf_file="/path/to/logging.cfg",
                logging_conf_defaults={"logfilename": "/tmp/worker.log"})

As with Python's ``fileConfig``, only load logging configurations you trust.

Config section
~~~~~~~~~~~~~~

If you're use TOML for configuration file, you can configure logging
via ``logging`` section in this file. See `example
<https://github.com/spotify/luigi/blob/master/examples/config.toml>`_
for more details.

Luigid CLI options:
~~~~~~~~~~~~~~~~~~~

``--background``
    Run daemon in background mode. Disable logging setup
    and set up log level to INFO for root logger.
``--logdir``
    set logging with INFO level and output in ``$logdir/luigi-server.log`` file


Worker CLI options:
~~~~~~~~~~~~~~~~~~~

``--logging-conf-file``
    Configuration file for logging.
``--logging-conf-defaults``
    JSON mapping of interpolation defaults for the logging configuration file.
``--log-level``
    Default log level.
    Available values: NOTSET, DEBUG, INFO, WARNING, ERROR, CRITICAL.
    Default DEBUG. See `Python documentation
    <https://docs.python.org/3/library/logging.html#logging-levels>`_
    For information about levels difference.


Configuration options resolution order:
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

1. no_configure_logging option
2. ``--background``
3. ``--logdir``
4. ``--logging-conf-file``
5. logging_conf_file option
6. ``logging`` section
7. ``--log-level``
8. log_level option
