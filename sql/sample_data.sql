-- Idempotent synthetic customer seed data (20 records: C101 - C120)

INSERT INTO public.customers (customer_id, first_name, last_name, email, phone, city)
VALUES
    ('C101', 'Aarav',   'Sharma',    'aarav.sharma@example.com',    '+1-555-0101', 'Seattle'),
    ('C102', 'Maya',    'Patel',     'maya.patel@example.com',      '+1-555-0102', 'Austin'),
    ('C103', 'Liam',    'OConnor',   'liam.oconnor@example.com',    '+1-555-0103', 'Boston'),
    ('C104', 'Sophia',  'Chen',      'sophia.chen@example.com',     '+1-555-0104', 'San Jose'),
    ('C105', 'Noah',    'Williams',  'noah.williams@example.com',   '+1-555-0105', 'Chicago'),
    ('C106', 'Olivia',  'Martinez',  'olivia.martinez@example.com', '+1-555-0106', 'Denver'),
    ('C107', 'Ethan',   'Kim',       'ethan.kim@example.com',       '+1-555-0107', 'Portland'),
    ('C108', 'Ava',     'Johnson',   'ava.johnson@example.com',     '+1-555-0108', 'Atlanta'),
    ('C109', 'Lucas',   'Brown',     'lucas.brown@example.com',     '+1-555-0109', 'Miami'),
    ('C110', 'Mia',     'Davis',     'mia.davis@example.com',       '+1-555-0110', 'Phoenix'),
    ('C111', 'Mason',   'Garcia',    'mason.garcia@example.com',    '+1-555-0111', 'Dallas'),
    ('C112', 'Isabella','Rodriguez', 'isabella.rodriguez@example.com','+1-555-0112','San Diego'),
    ('C113', 'Logan',   'Wilson',    'logan.wilson@example.com',    '+1-555-0113', 'Minneapolis'),
    ('C114', 'Amelia',  'Anderson',  'amelia.anderson@example.com', '+1-555-0114', 'Nashville'),
    ('C115', 'James',   'Taylor',    'james.taylor@example.com',    '+1-555-0115', 'Raleigh'),
    ('C116', 'Harper',  'Thomas',    'harper.thomas@example.com',   '+1-555-0116', 'Charlotte'),
    ('C117', 'Benjamin','Moore',     'benjamin.moore@example.com',  '+1-555-0117', 'Columbus'),
    ('C118', 'Evelyn',  'Jackson',   'evelyn.jackson@example.com',  '+1-555-0118', 'Detroit'),
    ('C119', 'Elijah',  'White',     'elijah.white@example.com',    '+1-555-0119', 'Salt Lake City'),
    ('C120', 'Charlotte','Harris',   'charlotte.harris@example.com','+1-555-0120', 'Pittsburgh')
ON CONFLICT (customer_id) DO NOTHING;
