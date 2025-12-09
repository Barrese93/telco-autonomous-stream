"""
Network Topology Generator for Neo4j Digital Twin

This script generates synthetic network topology data for Neo4j.
Can be extended to create more complex scenarios beyond the basic init.cypher.

Usage:
    python generate_topology.py [--routers N] [--services N] [--customers N]
"""

import argparse
from neo4j import GraphDatabase


class TopologyGenerator:
    def __init__(self, uri="bolt://localhost:7687", user="neo4j", password="password"):
        self.driver = GraphDatabase.driver(uri, auth=(user, password))

    def close(self):
        self.driver.close()

    def generate_advanced_topology(self, num_routers=100, num_services=5, num_customers=10):
        """
        Generate a more complex network topology than the basic init script.
        
        Args:
            num_routers: Number of routers to create
            num_services: Number of services to create
            num_customers: Number of customers to create
        """
        with self.driver.session() as session:
            # Create additional routers beyond the basic 50
            print(f"Creating {num_routers} routers...")
            session.run("""
                UNWIND range(51, $max_router) AS i
                CREATE (r:Router {
                    id: 'RTR_' + substring('000' + i, size(toString(i))),
                    hostname: 'router-extended-' + i,
                    status: 'ACTIVE',
                    model: 'Juniper-MX'
                })
            """, max_router=num_routers)

            # Create additional services
            print(f"Creating {num_services} additional services...")
            for i in range(3, num_services + 1):
                session.run("""
                    CREATE (s:Service {
                        id: $svc_id,
                        name: $svc_name,
                        type: 'Enterprise'
                    })
                """, svc_id=f"SVC_{i:03d}", svc_name=f"Service-{i}")

            # Create additional customers
            print(f"Creating {num_customers} additional customers...")
            for i in range(3, num_customers + 1):
                session.run("""
                    CREATE (c:Customer {
                        id: $cust_id,
                        name: $cust_name,
                        sla: $sla
                    })
                """, cust_id=f"CUST_{i:03d}", 
                     cust_name=f"Customer-{i}",
                     sla='Gold' if i % 2 == 0 else 'Silver')

            print("Advanced topology generated successfully!")

    def show_stats(self):
        """Display current graph statistics"""
        with self.driver.session() as session:
            result = session.run("""
                MATCH (r:Router) RETURN count(r) as routers
            """)
            routers = result.single()['routers']

            result = session.run("""
                MATCH (s:Service) RETURN count(s) as services
            """)
            services = result.single()['services']

            result = session.run("""
                MATCH (c:Customer) RETURN count(c) as customers
            """)
            customers = result.single()['customers']

            print(f"\n=== Graph Statistics ===")
            print(f"Routers: {routers}")
            print(f"Services: {services}")
            print(f"Customers: {customers}")


def main():
    parser = argparse.ArgumentParser(description='Generate network topology for Neo4j')
    parser.add_argument('--routers', type=int, default=100, help='Number of routers')
    parser.add_argument('--services', type=int, default=10, help='Number of services')
    parser.add_argument('--customers', type=int, default=20, help='Number of customers')
    parser.add_argument('--stats-only', action='store_true', help='Only show current stats')
    parser.add_argument('--uri', default='bolt://localhost:7687', help='Neo4j URI')
    parser.add_argument('--user', default='neo4j', help='Neo4j username')
    parser.add_argument('--password', default='password', help='Neo4j password')

    args = parser.parse_args()

    generator = TopologyGenerator(uri=args.uri, user=args.user, password=args.password)

    try:
        if args.stats_only:
            generator.show_stats()
        else:
            generator.generate_advanced_topology(
                num_routers=args.routers,
                num_services=args.services,
                num_customers=args.customers
            )
            generator.show_stats()
    finally:
        generator.close()


if __name__ == "__main__":
    main()
