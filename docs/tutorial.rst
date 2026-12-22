Tutorial
========

The ``imposm`` command has multiple sub-commands. This tutorial will explain the most important sub-commands: ``import`` and ``diff``.

Use the name of the sub-command as the second argument to start it. For example, to print the installed version number call the ``version`` sub-command::

  $ imposm version
  master-20180507-7ddba33


Preparation
^^^^^^^^^^^

Create database
---------------

This is step zero, since you have to do it only once. The following commands create a new PostgreSQL user (`osm`) and database (`osm`) with the PostGIS and the `hstore` extension enabled.

::

    sudo su postgres
    createuser --no-superuser --no-createrole --createdb osm
    createdb -E UTF8 -O osm osm
    psql -d osm -c "CREATE EXTENSION postgis;"
    psql -d osm -c "CREATE EXTENSION hstore;" # only required for hstore support
    echo "ALTER USER osm WITH PASSWORD 'osm';" |psql -d osm

You can change the names if you like, but we will use `osm` for user name, password and database name in all following examples.

You also need to make sure that the user is allowed to access the database from localhost. Your PostgreSQL `pg_hba.conf` should contain a line like::

    host    all             all             127.0.0.1/32          md5

(Don't forget to reload PostgreSQL after these changes.)

The following command should print the PostGIS version, if everything was successful::

    PGPASSWORD=osm psql -h 127.0.0.1 -d osm -U osm -c 'select postgis_version();'

Please `refer to the PostGIS <http://postgis.net/docs/index.html>`_ and `PostgreSQL documentation <http://www.postgresql.org/docs/9.3/interactive/manage-ag-createdb.html>`_ for more information.


Importing
^^^^^^^^^

The import process is separated into multiple steps.
You can combine most steps in one command, but we will explain each one in detail here.

Reading
-------

The first step is the reading of the OpenStreetMap data. Building the way and relation geometries requires random access to all nodes and ways, but this is not supported by the OSM PBF data format. Imposm needs to store all nodes, ways and relations in an intermediary data store that allows random access to these elements. It does this on-disk to keep the memory usage of Imposm low. Having lots of memory will still speed the import up, because your OS will use all free memory for caching of these files.
Imposm uses LevelDB key-value databases for this, which are fast and compact.

Imposm needs to know which OSM elements you want to have in your database. You can use the provided ``mapping.yml`` file for this tutorial, but you should read :doc:`mapping` for more information on how to define your own mapping.


To read an extract::

  imposm import -mapping mapping.yml -read germany.osm.pbf


Cache files
~~~~~~~~~~~

Imposm stores the cache files in `/tmp/imposm`. You can change that path with ``-cachedir``. Imposm can merge multiple OSM files into the same cache (e.g. when combining multiple extracts) with the ``-appendcache`` option or it can overwrite existing caches with ``-overwritecache``. Imposm will fail to ``-read`` if it finds existing cache files and if you don't specify either ``-appendcache`` or ``-overwritecache``.

.. note:: Existing OSM element caches can be reused after upgrading Imposm. Upgrading to Imposm 0.15.0 is an exception and you must reimport the data from the PBF file. Imposm warns you if you try to use an incompatible cache.

Use ``-cache-snappy`` to compress newly written LevelDB blocks for nodes, ways, and relations. Compression is off by default. Imposm always writes new blocks in ``coords`` and the diff indexes uncompressed.

Make sure that you have enough disk space for storing these cache files. The underlying LevelDB library will crash if it runs out of free space. 2-3 times the size of the PBF file is a good estimate for the cache size, even with -diff mode.

Writing
-------

The second step is the writing of OpenStreetMap features into the database. It reads the features from the cache from step one, builds all geometries and imports them into the according tables. It overwrites existing tables, :ref:`see below <production_tables>` for more information on how to update your database in production.

After writing the data, Imposm builds generalized tables and database indexes in parallel. Each generalized table becomes available for indexing and further generalization as soon as it commits. With ``-optimize``, Imposm clusters each table after its direct generalizations have finished and then builds its remaining indexes.

Use ``-workers`` to set the parallelism of each import stage. The default is ``-workers read:.75,write:.75,finalize:.5``. The PBF decoder pool and each coordinate, node, way, and relation cache pool get half the read count, rounded up. At ``GOMAXPROCS=32``, the read count is 24, giving 12 decoders and 12 workers per cache pool. The write stage uses 24 geometry writers, and finalization runs up to 16 PostGIS jobs. The finalization limit also applies to standalone ``-optimize``.

Nonnegative integers specify worker counts clamped to the range from 1 to ``GOMAXPROCS``, so ``write:0`` and ``write:1`` both use one worker. Decimal values specify a fraction of ``GOMAXPROCS`` greater than zero and at most one, rounded up to a whole worker. For example, ``write:1.0`` uses all available workers. Omitted stages keep their defaults, so ``-workers finalize:4`` changes only PostGIS parallelism.

With ``-write -diff``, Imposm also reopens and compacts the three LevelDB reverse indexes in the background. The import waits for compaction to finish before deploying tables or reporting completion.

Database connection
~~~~~~~~~~~~~~~~~~~

The ``import`` command opens a database for ``-write``, ``-optimize``, ``-deployproduction``, ``-revertdeploy``, and ``-removebackup``. A standalone ``-read`` only uses the local cache. The ``diff`` and ``run`` commands use the same connection settings to apply updates.

The ``-connection`` option accepts a URL (``postgis://username:password@host:port/databasename``) or PostgreSQL keyword/value pairs after ``postgis:``. You can use ``postgres:`` as an alias for ``postgis:`` in either form. The following commands connect over TCP and a Unix socket, respectively.

.. code-block:: sh

  imposm import -mapping mapping.yml -write -connection postgis://osm@localhost/osm
  imposm import -mapping mapping.yml -write -connection 'postgis: host=/var/run/postgresql dbname=osm user=osm'

PostgreSQL environment variables work for regular imports and updates as well as system tests. Use ``-connection postgis://`` to select PostGIS when supplying all connection details through the environment.

.. code-block:: sh

  PGHOST=localhost PGDATABASE=osm PGUSER=osm imposm import -mapping mapping.yml -write -connection postgis://

Explicit connection parameters override settings from a PostgreSQL service file, which in turn override the environment. Select a service with ``-connection 'postgis: service=maps'`` or ``PGSERVICE=maps``. Common variables are ``PGHOST``, ``PGPORT``, ``PGDATABASE``, and ``PGUSER`` for the destination, ``PGPASSWORD`` or ``PGPASSFILE`` for credentials, and ``PGSSLMODE`` for TLS. Other connection settings are interpreted by the `pgx driver <https://pkg.go.dev/github.com/jackc/pgx/v5/pgconn#ParseConfig>`_.

With no host configured, pgx checks common Unix socket directories on Unix and falls back to ``localhost`` if none exists. Use ``PGHOST=localhost`` to select TCP explicitly. Over TCP, the default ``sslmode=prefer`` tries TLS first and permits a plaintext fallback. Use ``sslmode=require`` to require encryption or ``sslmode=verify-full`` to also verify the server certificate and hostname.

You can combine reading and writing::

  imposm import -mapping mapping.yml -read hamburg.osm.pbf -write -connection postgis://osm:osm@localhost/osm


All tables are prefixed with ``osm_``, e.g. ``roads`` will create the table ``osm_roads``. You can change the prefix by appending ``?prefix=myprefix`` to the connection URL. Use ``NONE`` to disable prefixing::

  imposm import -mapping mapping.yml -write -connection 'postgis://osm:osm@localhost/osm?prefix=NONE'

.. note::
   If you're upgrading from a version that used lib/pq, check your connection string for these changes in pgx.

   * Remove ``binary_parameters`` and ``disable_prepared_binary_result``.
   * Replace ``fallback_application_name`` with ``application_name``.
   * If you used ``sslinline``, remove it and supply file paths in ``sslcert``, ``sslkey`` and ``sslrootcert``.
   * Encode spaces in URL query parameters as ``%20``. pgx treats ``+`` as a literal plus sign.


Limit to
~~~~~~~~

You can limit the imported geometries to polygon boundaries. You can load the limit-to polygons from GeoJSON files. Line strings and polygons will be clipped exactly at the limit to geometry. The GeoJSON needs to be in EPSG:4326.

Use longitude between -180° and 180° and latitude between -90° and 90°, including the endpoints. Each polygon ring needs at least four positions, with the first position repeated at the end. Imposm rejects invalid polygons, including self-intersecting rings and holes outside the outer ring.

With ``-srid 3857`` (the default), Imposm clips the limit polygons to the Web Mercator tile extent at about 85.05112878° north and south before projection. It discards polygons with no area inside that extent. With ``-srid 4326``, Imposm keeps the full latitude range.

Imposm skips features with ``"geometry": null`` and polygons or multipolygons with ``"coordinates": []``. It reports skipped, clipped and discarded counts in one warning per file load. A missing ``geometry`` member, missing or null coordinates, or a file with no usable polygons causes an error.

::

    imposm import -mapping mapping.yml -connection postgis://osm:osm@localhost/osm -read europe.osm.pbf -write -limitto germany.geojson


``-limitto`` also controls which elements are stored in the internal cache. You can configure a buffer around the original, unclipped WGS84 polygons with ``-limittocachebuffer`` to add more elements to your cache. This is necessary for getting complete polygons and line strings at the boundaries of your ``-limitto`` geometry.

Config file
~~~~~~~~~~~

The ``-config`` option reads a JSON configuration file. Its ``connection`` field accepts the same string as ``-connection``. A nonempty command-line value replaces the entire connection string from the file. The separate ``mapping`` file describes the OSM data and destination tables.

You can configure the following options:

- ``cachedir``
- ``cache_snappy`` (boolean, defaults to ``false``). Use ``-cache-snappy=false`` to override a config file that enables it.
- ``connection``
- ``limitto``
- ``limittocachebuffer``
- ``mapping``
- ``srid``
- ``diffdir``


Here is an example configuration::

    {
        "cachedir": "/tmp/imposm_cache",
        "connection": "postgis://osm:osm@localhost/osm",
        "mapping": "mapping.yml"
    }

And here is it in use::

    imposm import -config config.json -read hamburg.osm.pbf -write



Optimize
--------

With ``-optimize``, Imposm visits every mapped base and generalized table in the :ref:`import schema <production_tables>`. For tables with a geometry column, it creates a B-tree index on the GeoHash of the geometry's bounding box in WGS 84 and uses ``CLUSTER`` to put the rows in that index order. It runs ``ANALYZE`` on every table.

During both standalone ``-optimize`` and combined ``-write -optimize``, if more jobs are ready than there are free workers, Imposm starts jobs on the largest tables first. It uses PostgreSQL's table sizes, including out-of-line geometry data. A generalization is ranked by the size of its direct source. Once a generalized table is built, jobs that read it can compete for the next free worker using its own size.

::

  imposm import -config config.json -optimize

You can combine reading, writing and optimizing::

  imposm import -config config.json -read hamburg.osm.pbf -write -optimize


.. _production_tables:

Deploy production tables
------------------------

Since Imposm overwrites existing tables on import (``-write``), it is recommended to use different schemas for import and for production.
Imposm imports all tables into the ``import`` schema by default. For example, after the import the table ``osm_roads`` is accessible as ``import.osm_roads`` and not as ``osm_roads`` or ``public.osm_roads``.

.. note:: Database schemas are a feature of a few databases including PostgreSQL to define multiple namespaces for tables. Don't mistake this for database schemas (as in data model) which are discussed in :doc:`mapping`.

Imposm can `deploy` all imported tables by updating the schema of the tables.
To move all tables form ``import`` to the default schema ``public``::

  imposm import -mapping mapping.yml -connection postgis://osm:osm@localhost/osm -deployproduction

This will also remove all existing Imposm tables from ``backup`` and it will moves tables from the ``public`` to the ``backup`` schema.

You can revert a deploy (moving ``public`` tables to ``import`` and ``backup`` tables to ``public``)::

  imposm import -mapping mapping.yml -connection postgis://osm:osm@localhost/osm -revertdeploy

And you can remove the backup schema::

  imposm import -mapping mapping.yml -connection postgis://osm:osm@localhost/osm -removebackup

You can change the schema names with ``dbschema-import``, ``-dbschema-production`` and ``-dbschema-backup``

Other options
-------------

Projection
~~~~~~~~~~

Imposm uses the the web mercator projection (``EPSG:3857``) for the imports. You can change this with the ``-srid`` option. At the moment only EPSG:3857 and EPSG:4326 are supported.

.. _diff:

Updating
^^^^^^^^

Imposm can keep the OSM data up-to-date by importing changes from `OSM changes files <http://wiki.openstreetmap.org/wiki/OsmChange>`_.
It needs to cache a few more information to be able to update the database from diff files. You can enable this with the `-diff` option during the initial import.

::

  imposm import -config config.json -read hamburg.osm.pbf -write -diff -cachedir ./cache -diffdir ./diff

.. note:: Each diff import requires access to the cache files from this initial import. So it is a good idea to set ``-cachedir`` to a permanent location instead of `/tmp/`.

.. note:: You should not make changes to the mapping file after the initial import. Changes are not detected and this can result aborted updates or incomplete data.

`run`
-----

Imposm can automatically fetch and import diff files. It stores the current sequence in `last.state.txt` inside the `-diffdir` directory. The downloaded diff files are cached in this directory as well.

To start the update process::

  imposm run -config config.json

You can stop processing new diff files SIGTERM (``crtl-c``), SIGKILL or SIGHUP. You should create systemd/upstart/init.d service for ``imposm run`` to always run in background.

You can change to hourly updates by adding `replication_url: "https://planet.openstreetmap.org/replication/hour/"` and `replication_interval: "1h"` to the Imposm configuration. Same for daily updates (works also for Geofabrik updates): `replication_url: "https://planet.openstreetmap.org/replication/day/"` and `replication_interval: "24h"`.

At import time, Imposm compute the first diff sequence number by comparing the PBF input file timestamp and the latest state available in the remote server. Depending on the PBF generation process, this sequence number may not be correct, you can force Imposm to start with an earlier sequence number by adding a `diff_state_before` duration in your conf file. For example, `diff_state_before: 4h` will start with an initial sequence number generated 4 hours before the PBF generation time.


One-time update
---------------

You can also manually update an existing database by importing `OSM changes files <http://wiki.openstreetmap.org/wiki/OsmChange>`_. Changes files contain all edits made to the OSM dataset in a defined time-range. These files are `available at planet.openstreetmap.org <http://wiki.openstreetmap.org/wiki/Planet.osm/diffs>`_.

The ``diff`` sub-command requires similar options as the ``import`` sub-command. You can pass one or more XML changes files to ``diff``, instead of a PBF file for the ``-read`` option.

To update an existing database with three change files::

  imposm diff -config config.json changes-1.osc.gz changes-2.osc.gz changes-3.osc.gz

Imposm reads each diff's sequence number from its matching state file (``123.state.txt`` for ``123.osc.gz``) and records the last committed number in ``last.state.txt`` in the diff directory. Supply numbered diffs from the same replication feed in consecutive order. If the checkpoint is 100, the next diff must be 101, even after a long delay in publication. Imposm checks the whole list before importing any files.

By default Imposm skips leading diffs that the checkpoint already covers. If there is no numbered checkpoint, the first numbered file establishes the starting sequence. You can include unnumbered change files in the same command.

Use ``imposm diff -force`` to apply every file in command-line order, including duplicates, gaps, or earlier sequences. Each commit records the last numbered file it contains, so a forced replay can move the checkpoint backwards. A commit containing only unnumbered files preserves the checkpoint.

Remember that you have to make the initial import with the ``-diff`` option. See above.

.. note:: You should not make changes to the mapping file after the initial import. Changes are not detected and this can result aborted updates or incomplete data.

Recovering a missing sequence
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Suppose the checkpoint is 100 and the next file you have is 102. ``imposm run`` keeps requesting 101. With ``imposm diff``, a sequence error occurs before any file in that command is applied. If 101 is delayed or the publisher repairs it, supply 101 followed by 102, or let ``run`` fetch them. The publication timestamps can be hours or days apart.

If the publisher confirms that 101 was permanently skipped **and applying 102 to state 100 includes every edit**, stop ``run`` and apply 102 with its matching state file::

  imposm diff -config config.json -force 102.osc.gz

After the commit, the checkpoint records 102 and ``imposm run`` resumes at 103.

The presence of 102 alone cannot establish which edits it contains. If 101 contained edits that 102 omits, obtain the missing changes from the publisher. If those changes cannot be recovered or their coverage is uncertain, rebuild the cache and database together from a fresh extract for that feed.

Recovering an interrupted diff import
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

If ``diff`` or ``run`` reports an interrupted import, look for ``diff-in-progress`` in the cache directory. It records the first sequence or filename in the unfinished transaction. With ``-commit-latest``, several diffs can share that transaction. Imposm clears the marker after the PostGIS commit, cache flush, and any replication checkpoint write succeed.

Leave updates stopped while investigating. PostgreSQL can roll back a deleted row after Imposm has already removed the OSM element from LevelDB. Replaying the diff can then leave that row in PostGIS. A failure writing ``last.state.txt`` can also leave the checkpoint behind an already committed database.

Restore the OSM cache, its reverse indexes, PostGIS, and the replication checkpoint from the same completed update, then resume from that checkpoint. If you have no matching backup and cannot establish consistency, rebuild from a fresh extract. An interruption just before marker removal can leave all three states consistent. Once you verify consistency, you can remove the remaining marker and resume.

To apply specific files despite a marker, use ``imposm diff -force``. Imposm logs the override and keeps the original marker until the last supplied file commits and its caches and checkpoint are flushed. If the import fails partway, the marker continues to block ordinary ``diff`` and ``run``. Earlier files may already have committed.

Expire tiles
------------

Imposm can log where the OSM data was changed when it imports diff files. You can use the ``-expiretiles-dir`` option to specify a location where Imposm should log this information. Imposm creates files in the format `YYYYmmdd/HHMMSS.sss.tiles`` (e.g. ``20240629/212345.123.tiles``) inside this directory. The timestamp is the current time of the diff import, not the creation time of the diff. Each file contains a list with webmercator tiles in the format ``z/x/y`` (e.g. ``14/7321/1339``). All tiles are based on zoom level 14. You can change this with the ``-expiretiles-zoom`` option.
Imposm tries to keep the number of change tiles reasonable for large changes by "zooming out", e.g. a continent wide change would result in a few handful of tiles in zoom level 6, and not millions of tiles in level 14.
Both expire options can be set as ``expiretiles_dir`` and ``expiretiles_zoom`` in the JSON configuration.
