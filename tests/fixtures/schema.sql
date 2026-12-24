-- Минимальная тестовая схема, восстановленная по SQL-запросам пайплайна.
-- Это НЕ миграции CMS: реальную схему создаёт Payload.
DROP SCHEMA public CASCADE; CREATE SCHEMA public;
CREATE TABLE genres (id serial PRIMARY KEY, title text NOT NULL, slug text NOT NULL,
  created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now());
CREATE UNIQUE INDEX genres_title_unique_idx ON genres (title);
CREATE UNIQUE INDEX genres_slug_idx ON genres (slug);
CREATE TABLE media (id serial PRIMARY KEY, filename text UNIQUE, mime_type text, filesize int,
  width int, height int, url text, alt text,
  created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now());
CREATE TABLE content (id serial PRIMARY KEY, type text, title_en text, title_ru text, original_title text,
  slug text UNIQUE, description jsonb, release_year int, duration int, rating numeric, age_rating int,
  player_link text, status text, _status text, shikimori_id text, kodik_id text, kinopoisk_id text,
  franchise_id text, release_status text, next_episode_number int, next_episode_at bigint,
  meta_title text, meta_description text, meta_image_id int, poster_id int, backdrop_id int,
  created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now());
CREATE TABLE content_rels (id serial PRIMARY KEY, parent_id int REFERENCES content(id) ON DELETE CASCADE,
  path text, genres_id int REFERENCES genres(id) ON DELETE CASCADE, "order" int);
CREATE TABLE _content_v (id serial PRIMARY KEY, parent_id int REFERENCES content(id) ON DELETE CASCADE,
  version_type text, version_title_en text, version_title_ru text, version_original_title text,
  version_slug text, version_description jsonb, version_release_year int, version_duration int,
  version_rating numeric, version_age_rating int, version_player_link text, version_status text,
  version__status text, version_shikimori_id text, version_kodik_id text, version_franchise_id text,
  version_release_status text, version_next_episode_number int, version_next_episode_at bigint,
  version_meta_title text, version_meta_description text, version_meta_image_id int,
  version_poster_id int, version_backdrop_id int, version_updated_at timestamptz,
  version_created_at timestamptz, latest boolean, updated_at timestamptz DEFAULT now());
CREATE TABLE _content_v_rels (id serial PRIMARY KEY, parent_id int REFERENCES _content_v(id) ON DELETE CASCADE,
  path text, genres_id int REFERENCES genres(id) ON DELETE CASCADE, "order" int);
CREATE TABLE seasons (id serial PRIMARY KEY, content_id int REFERENCES content(id) ON DELETE CASCADE,
  season_number int, title text, release_year int,
  created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now());
CREATE TABLE episodes (id serial PRIMARY KEY, season_id int REFERENCES seasons(id) ON DELETE CASCADE,
  episode_number int, title text, description text, player_link text, airing_at bigint,
  first_available_at timestamptz, sources_count int,
  created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now());
