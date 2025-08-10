# Presence Service

## Table of Contents
* [General Info](#general-information)
* [Documentation](#documentation)
* [Technologies Used](#technologies-used)

## General Information
The Presence System is a microservice providing capabilities for managing presence, statuses, and group memberships. It allows users to communicate their current status (online, idle, offline) and custom statuses, as well as managing their relationships within groups for better scalability. The system operates as a Resource Server, utilizing scopes to manage access permissions.

The primary functional requirements of the Feedback System involve:
- receiving Heartbeat signals;
- storing presence status;
- allowing user status configuration;
- real-time publishing - system must allow clients to connect via SSE and subscribe to specific groups to receive real-time updates.


## Documentation
Complete documentation is available in the [system documentation](https://github.com/dawidbladek0831/f23).

## Technologies Used
- Spring
- Keycloak