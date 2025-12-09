// 1. Create Constraints for Performance (Indexes)
CREATE CONSTRAINT FOR (r:Router) REQUIRE r.id IS UNIQUE;
CREATE CONSTRAINT FOR (s:Service) REQUIRE s.id IS UNIQUE;
CREATE CONSTRAINT FOR (c:Customer) REQUIRE c.id IS UNIQUE;

// 2. Create Routers (Simulate 50 Core Routers)
UNWIND range(1, 50) AS i
CREATE (r:Router {
    id: 'RTR_' + substring('000' + i, size(toString(i))),
    hostname: 'router-loc-' + i,
    status: 'ACTIVE',
    model: 'Cisco-ASR'
});

// 3. Create Services (Simulate critical services)
CREATE (s1:Service {id: 'SVC_001', name: 'TelcoProvider-A-VPN-Enterprise', type: 'Connectivity'});
CREATE (s2:Service {id: 'SVC_002', name: 'TelcoProvider-B-5G-Core', type: 'Mobile'});

// 4. Create Dependency Relationships (Router -> Service)
// Simulate that services depend on specific routers
MATCH (r:Router), (s:Service {id: 'SVC_001'}) WHERE r.id IN ['RTR_001', 'RTR_002', 'RTR_005']
CREATE (s)-[:DEPENDS_ON]->(r);

MATCH (r:Router), (s:Service {id: 'SVC_002'}) WHERE r.id IN ['RTR_010', 'RTR_011', 'RTR_001']
CREATE (s)-[:DEPENDS_ON]->(r);

// 5. Create Customers
CREATE (c1:Customer {id: 'CUST_001', name: 'Enterprise-Client-A', sla: 'Platinum'});
CREATE (c2:Customer {id: 'CUST_002', name: 'Government-Client-B', sla: 'Gold'});

// 6. Assign Customers to Services
MATCH (c:Customer {id: 'CUST_001'}), (s:Service {id: 'SVC_001'}) CREATE (c)-[:SUBSCRIBES_TO]->(s);
MATCH (c:Customer {id: 'CUST_002'}), (s:Service {id: 'SVC_002'}) CREATE (c)-[:SUBSCRIBES_TO]->(s);
