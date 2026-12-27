# Orders Service

This is a Spring Boot microservice project for the **eCommerce Orders Backend Service**.\
The service offers RESTful endpoints for incoming CRUD operations from the outside.\
It "talks" internally with other eCommerce services via event-driven async communication 
using a Kafka broker.

Since this is an educational / portfolio project, it doesn't implement any kind of authentication.\
The project is meant to run exclusively on a local environment.

The orders database tables are being filled with order data by a SQL
script. The script runs on application startup.\
The [H2 Console Web-App](http://localhost:9000/h2-console) can be opened in your internet browser.

Please be aware of the port being used in the docker command (9000) and the one configured in the 
[application.yml](src/main/resources/application.yml) file within the source code. They must be the same.


