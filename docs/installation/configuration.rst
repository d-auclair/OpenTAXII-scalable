=============
Configuration
=============

.. highlight:: sh

OpenTAXII can be configured using YAML configuration files.


Default configuration
=====================

OpenTAXII has default :github-file:`configuration file <opentaxii/defaults.yml>` built in.

By default:
    - Provided Persistence API and Authentication API implementations are for SQL DB backends and use sqlite3 backend.
    - The sqlite3 database files will be automatically created in ``/tmp/data.db`` and ``/tmp/auth.db``.
    - Services, collections and accounts are not configured automatically. This requires a manual operation (see below).
    - No signal hooks are attached.
    - There is only taxii1 support, taxii2 is disabled


Default configuration file looks like this:

.. code-block:: yaml

    ---
    domain: "localhost:9000"

    support_basic_auth: yes
    return_server_error_details: no
    max_content_length: 209715200

    auth_api:
      class: opentaxii.auth.sqldb.SQLDatabaseAPI
      parameters:
        db_connection: sqlite:////tmp/auth.db
        create_tables: yes
        secret: SECRET-STRING-NEEDS-TO-BE-CHANGED
        token_ttl_secs: 3600

    taxii1:
      save_raw_inbox_messages: yes
      xml_parser_supports_huge_tree: yes
      count_blocks_in_poll_responses: no
      unauthorized_status: UNAUTHORIZED
      hooks:
      persistence_api:
        class: opentaxii.persistence.sqldb.SQLDatabaseAPI
        parameters:
          db_connection: sqlite:////tmp/data.db
          create_tables: yes

    taxii2:

    logging:
      opentaxii: info
      root: info

.. note::
  OpenTAXII uses a SQLite Database by default wich is intended only when running OpenTAXII in a development environment. Please use different SQL DB backend for running in a production environment.

An example of custom configuration that allows OpenTAXII to connect to production-ready PostgreSQL database:

.. code-block:: yaml

    ---
    auth_api:
      class: opentaxii.auth.sqldb.SQLDatabaseAPI
      parameters:
        db_connection: postgresql://username:P@ssword@db.example.com:5432/databasename
        create_tables: yes
        secret: replace-with-a-long-random-production-secret

    taxii1:
      persistence_api:
        class: opentaxii.persistence.sqldb.SQLDatabaseAPI
        parameters:
          db_connection: postgresql://username:P@ssword@db.example.com:5432/databasename
          create_tables: yes


Properties
==========

    - ``domain`` — domain that will be used in service URLs in TAXII responses.
    - ``support_basic_auth`` — enable/disable Basic Authentication support. If disabled, only JWT authentication is allowed.
    - ``return_server_error_details`` — allow OpenTAXII to return error details in error-status TAXII response.
    - ``max_content_length`` — global request-body limit in bytes for TAXII 1
      and management endpoints. Bodies are rejected while streaming, before
      XML, form, or JSON parsing.
    - ``auth_api`` — configuration properties for Authentication API implementation.

      - ``class`` — the full import name of the class to use
      - ``parameters`` — the parameters used to instantiate the class

        - ``db_connection`` — the database connetion string
        - ``create_tables`` — boolean, if true, create tables on startup
        - ``secret`` — the secret used to sign generated tokens. The built-in
          default is insecure and logs an ERROR; replace it in production.
        - ``token_ttl_secs`` — number of seconds that generated tokens are valid

    - ``taxii1`` — taxii1-specific settings

      - ``save_raw_inbox_message`` — enable/disable storing of raw TAXII Inbox messages via Persistence API's ``create_inbox_message`` method. This is useful for bookkeeping but significantly increases storage requirements.
      - ``xml_parser_supports_huge_tree`` — enable/disable security restrictions in `lxml <http://lxml.de/>`_ library to allow support for very deep trees and very long text content. If this is disabled, OpenTAXII will not be able to parse TAXII messages with content blocks larger than roughly 10MB.
      - ``count_blocks_in_poll_responses`` — enable/disable total count in TAXII Poll responses. It is disabled by default since ``count`` operation might be `very slow <https://wiki.postgresql.org/wiki/Slow_Counting>`_ in some SQL DBs.
      - ``unauthorized_status`` — TAXII status type for authorization error. "UNAUTHORIZED" by default. see `libtaxii.constants.ST_TYPES_11 <https://libtaxii.readthedocs.io/en/stable/api/constants.html#libtaxii.constants.ST_TYPES_11>`_ for the list of available values.
      - ``hooks`` - custom python module with signal subscriptions to import. See :ref:`documentation on custom signals<custom-signals>` and :github-file:`an example <examples/hooks.py>`.
      - ``persistence_api`` — configuration properties for Persistence API implementation.

        - ``class`` — the full import name of the class to use
        - ``parameters`` — the parameters used to instantiate the class

          - ``db_connection`` — the database connetion string
          - ``create_tables`` — boolean, if true, create tables on startup

    - ``taxii2`` — taxii2-specific settings

      - ``persistence_api`` — configuration properties for Persistence API implementation.

        - ``class`` — the full import name of the class to use
        - ``parameters`` — the parameters used to instantiate the class

          - ``db_connection`` — the database connetion string
          - ``create_tables`` — boolean, if true, create tables on startup
          - ``stream_idle_transaction_timeout_seconds`` — PostgreSQL-only,
            transaction-local minimum timeout for an idle object-read
            stream (default: 900 seconds). Lower effective database, role, or
            connection values are raised to this minimum for streaming and
            byte-bounded page transactions; higher values are preserved. Set
            to ``0`` to disable this minimum.
          - ``postgresql_disable_incremental_sort`` — disable PostgreSQL
            incremental sort inside object-read transactions (default:
            enabled). This prevents a date-only index scan and sort from
            displacing the ordered collection pagination index on collections
            with many historical versions. Set to ``no`` to retain the
            database's normal planner setting.
          - ``stream_objects_batch_size`` — number of PostgreSQL rows fetched
            at once by an unbounded read stream (default: 16384). Increasing
            this reduces cursor round trips but increases memory use and the
            time that the transaction can remain idle while rows are
            transmitted.
          - ``page_objects_batch_size`` — maximum PostgreSQL rows requested by
            each internal keyset query while assembling a byte-bounded page
            (default: 10). A page starts with one row and doubles successful
            batches up to this value. Lower values limit both blocking query
            duration and memory spikes from unusually large objects; higher
            values reduce database round trips for collections of small
            objects.
          - ``max_page_bytes`` — approximate maximum combined UTF-8 size of
            encoded STIX objects in one explicitly paged objects response
            (default: 26214400, or 25 MiB). The server may return fewer objects
            than the requested ``limit`` and supplies ``more`` and ``next`` to
            continue. A single object larger than the budget is returned by
            itself so pagination always advances. Requests without ``limit``
            use the unbounded PostgreSQL stream regardless of this setting.
            Set to ``0`` to disable the byte cap on explicitly paged requests.

      - ``max_content_length`` — TAXII 2 request-body limit in bytes. The body
        is rejected while streaming, before JSON parsing. Required field.
      - ``allow_custom_properties`` — boolean, if true, allow custom stix2 properties when posting objects (default: true)
      - ``public_discovery`` - boolean, if true, do not require authentication for discovery of api roots (default: false)
      - ``title`` - title of the server, returned as part of the discovery of api roots. Required field
      - ``contact`` - contact for the server, returned as part of the discovery of api roots
      - ``description`` - description of the server, returned as part of the discovery of api roots

    - ``logging`` — logging configuration.


.. _custom-configuration:

Custom configuration
====================

To pass custom configuration to OpenTAXII server, specify an absolute path to your
configuration file in environment variable ``OPENTAXII_CONFIG``.::

	$ export OPENTAXII_CONFIG=/path/to/configuration/file.yml


This configuration file may fully or partially override default settings.

Example custom configuration:

.. _configuration-example:

.. code-block:: yaml

    ---
    domain: taxii.mydomain.com
    support_basic_auth: no

    auth_api:
      class: opentaxii.auth.sqldb.SQLDatabaseAPI
      parameters:
        db_connection: postgresql://scott:tiger@localhost:5432/mydatabase
        create_tables: yes
        secret: aueHenjitweridUcviapEbsJocdiDrelHonsyorl

    taxii1:
      xml_parser_supports_huge_tree: no
      hooks: mypackage.opentaxii.custom_hooks
      persistence_api:
        class: mypackage.opentaxii.CustomPersistenceAPI
        parameters:
          rest_api: http://rest.mydomain.com/api

The built-in implementation of the Persistence and Authentication APIs support SQLite, PostgreSQL, MySQL, and other SQL databases. Check `SQLAlchemy website <http://www.sqlalchemy.org/>`_ to get the full list.

OpenTAXII CLI tools are implemented to call corresponding API methods and support any API implementation.

Environment variables configuration
===================================

You can (re)define any configuration option with environment variables. Start variable name with ``OPENTAXII_``. Use ``__`` to separate parts of the config path. Use uppercase. Specify values in YAML syntax.

.. code-block:: bash

    export OPENTAXII_DOMAIN='taxii.mydomain.com'
    export OPENTAXII_SUPPORT_BASIC_AUTH='no'
    export OPENTAXII__PERSISTENCE_API__CLASS='mypackage.opentaxii.CustomPersistenceAPI'
    export OPENTAXII__AUTH_API__PARAMETERS__SECRET='aueHenjitweridUcviapEbsJocdiDrelHonsyorl'

Environment variables applied after all other configs and can be used to redefine any option.

.. rubric:: Next steps

Continue to the :doc:`Running OpenTAXII <running>` page to see how to run OpenTAXII.

.. vim: set spell spelllang=en:
