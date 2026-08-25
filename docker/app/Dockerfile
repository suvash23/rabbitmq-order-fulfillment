FROM php:8.3-cli-alpine

# Install system dependencies required for PostgreSQL and sockets
RUN apk add --no-cache \
    $PHPIZE_DEPS \
    linux-headers \
    libpq-dev \
    libzip-dev \
    unzip \
    git \
    bash

# Install PHP extensions
# We need pdo_pgsql for Laravel DB routing
# sockets is required by php-amqplib for RabbitMQ!
# pcntl is required for Laravel Queue workers (signals)
RUN docker-php-ext-install \
    pdo_pgsql \
    sockets \
    pcntl \
    zip

# Install Composer
COPY --from=composer:latest /usr/bin/composer /usr/bin/composer

WORKDIR /var/www/html

# Expose port and start Laravel artisan serve
CMD php artisan serve --host=0.0.0.0 --port=8000
