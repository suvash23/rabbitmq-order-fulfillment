<?php

return [

    /*
    |--------------------------------------------------------------------------
    | RabbitMQ Connection Settings
    |--------------------------------------------------------------------------
    |
    | These values are read from the .env file so that nothing sensitive is
    | hard-coded.  Inside Docker Compose the service name 'rabbitmq' acts as
    | the hostname because all services share the same bridge network.
    |
    */

    'host' => env('RABBITMQ_HOST', 'rabbitmq'),
    'port' => env('RABBITMQ_PORT', 5672),
    'user' => env('RABBITMQ_USER', 'user'),
    'password' => env('RABBITMQ_PASSWORD', 'password'),
    'vhost' => env('RABBITMQ_VHOST', '/'),

];
