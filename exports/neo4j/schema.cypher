CREATE CONSTRAINT user_id_unique IF NOT EXISTS FOR (u:User) REQUIRE u.id IS UNIQUE;
CREATE CONSTRAINT post_id_unique IF NOT EXISTS FOR (p:Post) REQUIRE p.id IS UNIQUE;
CREATE INDEX user_city_idx IF NOT EXISTS FOR (u:User) ON (u.city);
CREATE INDEX post_likes_idx IF NOT EXISTS FOR (p:Post) ON (p.likes_count);
