\getenv app_password GOSSIP_DB_PASSWORD
CREATE ROLE gossip LOGIN PASSWORD :'app_password';
CREATE EXTENSION vector;
GRANT USAGE,CREATE ON SCHEMA public TO gossip;
