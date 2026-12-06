
import {
  Network,
  Zap,
  ServerOff,
  Share2,
  ListChecks,
  Feather,
} from 'lucide-react';

// Shared team GitHub repository and README documentation
export const REPO_URL =
  'https://github.com/Shivam0810-mis/MeshWeaver-Zero-Dependency-P2P-Async-Task-Broker';

export const DOCS_URL =
  'https://github.com/Shivam0810-mis/MeshWeaver-Zero-Dependency-P2P-Async-Task-Broker#readme';

// Navigation links
export const NAV = [
  ['Home', '#home'],
  ['Features', '#features'],
  ['How It Works', '#how'],
  ['Architecture', '#architecture'],
  ['Technology', '#technology'],
  ['Live Demo', '#live-demo'],
  ['Documentation', '#start'],
];

// Status from repository inspection (branch: member-3-worker)
// Implemented | In progress | Planned
export const FEATURES = [
  [
    Network,
    'Peer-to-Peer Communication',
    'TCP + JSON messaging between peer nodes. Network module is not yet in the repository.',
    'Planned',
  ],
  [
    Zap,
    'Asynchronous Task Processing',
    'Built on asyncio; workers run registered handlers with execution timeouts and exception handling.',
    'Implemented',
  ],
  [
    ServerOff,
    'Zero External Broker',
    'Design goal: no RabbitMQ or Redis. Core uses only the Python standard library.',
    'In progress',
  ],
  [
    Share2,
    'Distributed Task Execution',
    'Broker queue, scheduler, dispatcher and peer registry exist; cross-node dispatch awaits the network layer.',
    'In progress',
  ],
  [
    ListChecks,
    'Task Status Management',
    'Shared task models, status enums, deadlines and SQLite persistence.',
    'Implemented',
  ],
  [
    Feather,
    'Lightweight Python Architecture',
    'Python 3.11+, standard library only at runtime; pytest is optional for dev.',
    'Implemented',
  ],
];

export const ARCH = [
  ['Peer Node', 'meshweaver/network', 'Planned'],
  ['Message Model', 'models/message.py, enums.py', 'Implemented'],
  ['Communication Layer', 'TCP + JSON', 'Planned'],
  ['Task Management', 'broker: queue, scheduler, dispatcher, peers', 'Implemented'],
  ['Worker / Execution', 'worker: registry, timeouts', 'Implemented'],
  ['Result Handling', 'worker/result.py + SQLite storage', 'Implemented'],
];

export const PLANNED = [
  [
    'Distributed Hash Table (Kademlia)',
    'Peer discovery and shared network state without a central database.',
  ],
  [
    'Gossip Protocol Engine',
    'Nodes broadcast CPU/RAM load to nearest neighbours.',
  ],
  [
    'Task Serializer (cloudpickle)',
    'Ship Python functions to remote peers. Note: third-party dependency and remote-code-execution risk, so review it against the zero-dependency goal.',
  ],
];

export const TECH = [
  'Python 3.11+',
  'asyncio',
  'TCP',
  'JSON',
  'SQLite',
  'unittest',
  'logging',
  'Git / GitHub',
];

export const STEPS = [
  'Task Creator creates a task',
  'Task enters MeshWeaver',
  'Peers coordinate',
  'A peer processes the task',
  'Result is returned',
  'Task status is updated',
];

export const USES = [
  'Distributed computing experiments',
  'Background task processing',
  'Peer-based workload sharing',
  'Lightweight task coordination',
  'Decentralized application development',
];

export const TEAM = [
  'Network and P2P',
  'Broker and Scheduling',
  'Worker and Async Execution',
  'Integration, Storage and Quality',
];
