# ADR 0005: Weather from Open-Meteo for the 27 state capitals only

**Status:** accepted · **Date:** 2026-12

## Context
The project wants to ask whether rain delays deliveries. Weather has to be attached to orders, and customers live in thousands of cities, while the free weather API limits how much can be requested.

## Options considered
- **Hourly weather for the 27 state capitals, joined to an order through the customer's state** (chosen).
- Weather for the top few hundred cities (about 75% of orders): finer, but many more API calls, a lookup table to maintain and a fallback for the other cities.
- One weather location for the whole country: far too coarse for a country this size.
- A paid weather service: higher quality, but costs money and needs an account.

## Decision
Load 14 hourly variables from the Open-Meteo archive API for each state capital, store them in UTC in `bronze.weather_observations`, and let gold convert them to each capital's local calendar day. `bronze.state_capitals` (state, city, coordinates, IANA time zone) comes from a public municipalities dataset and is created once.

## Rationale
- 27 locations keep the load small and the rate limit manageable, and every customer maps to a location through their state.
- The state is a clean join key already present on every customer.
- Capitals are large cities with the best data, and their time zone is known.

## Trade-offs
- One capital stands in for a whole state, so the weather for a city far from its capital is only a rough proxy (a state like Amazonas is very large).
- Open-Meteo's free tier is for non-commercial use and can time out, so the loader retries and commits per capital.
- Weather in UTC must be converted to local days before it is compared with orders.
