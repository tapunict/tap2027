-- Reference data for the federation demo: the 10 stores of the
-- Datagen pizza_orders quickstart (store_id 1..10).
CREATE TABLE stores (
  store_id  integer PRIMARY KEY,
  name      text NOT NULL,
  city      text NOT NULL,
  region    text NOT NULL,
  opened_on date NOT NULL
);

INSERT INTO stores VALUES
  (1,  'Etna Slice',        'Catania',   'Sicily',   '2015-03-01'),
  (2,  'Ortigia Oven',      'Siracusa',  'Sicily',   '2017-06-15'),
  (3,  'Conca d''Oro',      'Palermo',   'Sicily',   '2012-09-10'),
  (4,  'Stretto Pizza',     'Messina',   'Sicily',   '2019-01-20'),
  (5,  'Barocco',           'Ragusa',    'Sicily',   '2020-05-05'),
  (6,  'Vesuvio',           'Napoli',    'Campania', '2010-02-14'),
  (7,  'Margherita 1889',   'Napoli',    'Campania', '2011-11-11'),
  (8,  'Colosseo Crust',    'Roma',      'Lazio',    '2016-04-21'),
  (9,  'Navigli Pizza',     'Milano',    'Lombardy', '2018-10-01'),
  (10, 'Mole Margherita',   'Torino',    'Piedmont', '2021-07-07');
