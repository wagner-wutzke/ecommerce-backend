# Inventory Service

This is a Spring Boot microservice project for the **eCommerce Inventory Backend Service**.\
The service offers RESTful endpoints for incoming CRUD operations from the outside.\
It "talks" internally with other eCommerce services via event-driven async communication
using a Kafka broker.

Since this is an educational / portfolio project, it doesn't implement any kind of authentication.\
The project is meant to run exclusively on a local environment.

For further information, please go to the documentation in the
[microservice-ecommerce-orders](https://github.com/wagner-wutzke/ecommerce-backend/tree/main/ecommerce-inventory-service) 
project.

Please be aware of the port being used in the docker command (9020) and the one configured in the
[application.yml](src/main/resources/application.yml) file within the source code. They must be the same.

