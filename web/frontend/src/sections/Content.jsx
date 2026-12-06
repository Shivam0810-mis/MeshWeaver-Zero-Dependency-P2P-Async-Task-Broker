
import { motion } from 'framer-motion';
import Section from '../components/Section';
import Badge from '../components/Badge';
import CodeBlock from '../components/CodeBlock';
import NetworkGraph from '../components/NetworkGraph';

import {
  FEATURES,
  ARCH,
  PLANNED,
  TECH,
  STEPS,
  USES,
  TEAM,
  REPO_URL,
  DOCS_URL,
} from '../data/content';

const Card = ({ children, className = '' }) => (
  <motion.div
    whileHover={{ y: -4 }}
    className={`glass p-6 hover:border-acc/60 hover:shadow-[0_0_30px_-8px_#8B5CF6] transition ${className}`}
  >
    {children}
  </motion.div>
);

export function About() {
  return (
    <Section id="about" eyebrow="About" title="What is MeshWeaver?">
      <div className="grid md:grid-cols-2 gap-10 items-center">
        <p className="text-mute leading-relaxed">
          MeshWeaver is a Python peer-to-peer task broker. Connected nodes are
          meant to share task messages, run work asynchronously and return
          results, with reduced reliance on a centralized broker such as
          RabbitMQ or Redis. Tasks and peers are stored in SQLite, and the core
          uses only Python’s standard library.
        </p>
        <NetworkGraph />
      </div>
    </Section>
  );
}

export function ProblemSolution() {
  return (
    <Section eyebrow="Why" title="Problem and Solution">
      <div className="grid md:grid-cols-2 gap-6">
        <Card className="border-red-400/30">
          <h3 className="font-bold text-red-300">Problem</h3>
          <ul className="mt-3 space-y-2 text-mute list-disc pl-5">
            <li>Task systems often rely on centralized broker infrastructure.</li>
            <li>External brokers add infrastructure requirements.</li>
            <li>Distributed workloads need efficient coordination.</li>
          </ul>
        </Card>

        <Card className="border-cy/40">
          <h3 className="font-bold text-cy">Solution</h3>
          <ul className="mt-3 space-y-2 text-mute list-disc pl-5">
            <li>MeshWeaver aims to provide peer-to-peer task coordination.</li>
            <li>Peers exchange task messages.</li>
            <li>Asynchronous processing supports non-blocking work.</li>
            <li>No external message broker is required.</li>
          </ul>
        </Card>
      </div>
    </Section>
  );
}

export function Features() {
  return (
    <Section id="features" eyebrow="Features" title="Core Features">
      <div className="grid sm:grid-cols-2 lg:grid-cols-3 gap-5">
        {FEATURES.map(([I, t, d, s]) => (
          <Card key={t}>
            <div className="flex justify-between">
              <I className="text-cy" />
              <Badge s={s} />
            </div>
            <h3 className="mt-4 font-bold">{t}</h3>
            <p className="mt-2 text-sm text-mute">{d}</p>
          </Card>
        ))}
      </div>
      <p className="mt-4 text-xs text-mute">
        Status reflects inspection of the repository (branch member-3-worker).
      </p>
    </Section>
  );
}

export function HowItWorks() {
  return (
    <Section id="how" eyebrow="Workflow" title="How It Works">
      <ol className="grid sm:grid-cols-2 lg:grid-cols-3 gap-5">
        {STEPS.map((s, i) => (
          <motion.li
            key={s}
            initial={{ opacity: 0, y: 20 }}
            whileInView={{ opacity: 1, y: 0 }}
            viewport={{ once: true }}
            transition={{ delay: i * 0.12 }}
            className="glass p-5 relative"
          >
            <span className="grad text-3xl font-extrabold">{i + 1}</span>
            <p className="mt-2">{s}</p>

            {i % 3 < 2 && (
              <span
                aria-hidden
                className="hidden lg:block absolute -right-4 top-1/2 text-cy z-10"
              >
                →
              </span>
            )}
          </motion.li>
        ))}
      </ol>
      <p className="mt-4 text-xs text-mute">
        Conceptual flow; cross-node steps depend on the planned network layer.
      </p>
    </Section>
  );
}

export function Architecture() {
  return (
    <Section
      id="architecture"
      eyebrow="Architecture"
      title="System Architecture"
    >
      <div className="grid sm:grid-cols-2 lg:grid-cols-3 gap-4">
        {ARCH.map(([n, d, s]) => (
          <Card key={n}>
            <div className="flex justify-between gap-2">
              <h3 className="font-bold">{n}</h3>
              <Badge s={s} />
            </div>
            <p className="mt-2 font-mono text-xs text-mute">{d}</p>
          </Card>
        ))}
      </div>

      <h3 className="mt-12 font-bold text-lg">
        Proposed (not yet implemented)
      </h3>

      <div className="mt-4 grid md:grid-cols-3 gap-4">
        {PLANNED.map(([n, d]) => (
          <Card key={n} className="border-dashed">
            <Badge s="Planned" />
            <h4 className="mt-3 font-semibold">{n}</h4>
            <p className="mt-1 text-sm text-mute">{d}</p>
          </Card>
        ))}
      </div>
    </Section>
  );
}

export function Technology() {
  return (
    <Section id="technology" eyebrow="Stack" title="Technology Stack">
      <ul className="flex flex-wrap gap-3">
        {TECH.map((t) => (
          <li
            key={t}
            className="glass px-5 py-3 font-mono text-sm hover:border-cy/60"
          >
            {t}
          </li>
        ))}
      </ul>
    </Section>
  );
}

export function GettingStarted() {
  return (
    <Section
      id="start"
      eyebrow="Docs"
      title="Installation and Getting Started"
    >
      <div className="grid md:grid-cols-2 gap-5">
        <CodeBlock
          title="Clone Team Repository"
          code={
            'git clone https://github.com/Shivam0810-mis/MeshWeaver-Zero-Dependency-P2P-Async-Task-Broker.git\ncd MeshWeaver-Zero-Dependency-P2P-Async-Task-Broker\n# Python 3.11+'
          }
        />

        <CodeBlock
          title="Run tests"
          code={'python -m unittest discover -s tests -v'}
        />

        <CodeBlock
          title="Start the web backend"
          code={
            'python -m pip install -r web/requirements.txt\npython -m uvicorn web.app:app --host 127.0.0.1 --port 8000'
          }
        />

        <CodeBlock
          title="Start the frontend"
          code={'cd frontend\nnpm install\nnpm run dev'}
        />
      </div>

      <p className="mt-4 text-xs text-mute">
        The frontend and web backend run in separate terminals. The current
        demo uses local in-process transport; it is not yet a remote TCP P2P
        deployment.
      </p>
    </Section>
  );
}

export function UseCases() {
  return (
    <Section eyebrow="Potential" title="Use Cases">
      <ul className="grid sm:grid-cols-2 lg:grid-cols-3 gap-4">
        {USES.map((u) => (
          <li key={u}>
            <Card>{u}</Card>
          </li>
        ))}
      </ul>
    </Section>
  );
}

export function Team() {
  const members = [
    {
      name: 'Member 1',
      role: TEAM[0],
      github: '',
    },
    {
      name: 'Manish Bisht',
      role: TEAM[1],
      github: 'https://github.com/MANISHBISHT24',
    },
    {
      name: 'Divya Andra',
      role: TEAM[2],
      github: 'https://github.com/andradivya2402',
    },
    {
      name: 'Shivam Saxena',
      role: TEAM[3],
      github: 'https://github.com/Shivam0810-mis',
    },
  ];

  return (
    <Section eyebrow="People" title="Project Team">
      <div className="grid sm:grid-cols-2 lg:grid-cols-4 gap-5">
        {members.map((member) => (
          <Card key={member.name}>
            <div className="h-12 w-12 rounded-full bg-gradient-to-br from-acc to-cy" />
            <h3 className="mt-4 font-bold">{member.name}</h3>
            <p className="text-sm text-cy">{member.role}</p>

            {member.github ? (
              <a
                href={member.github}
                target="_blank"
                rel="noopener noreferrer"
                className="text-xs text-mute underline hover:text-cy"
              >
                View GitHub Profile ↗
              </a>
            ) : (
              <span className="text-xs text-mute">
                GitHub profile coming soon
              </span>
            )}
          </Card>
        ))}
      </div>
    </Section>
  );
}

export function CTA() {
  return (
    <Section>
      <div className="glass p-10 text-center">
        <h2 className="text-3xl font-extrabold">
          Ready to Explore{' '}
          <span className="grad">Decentralized Task Processing?</span>
        </h2>

        <p className="mt-3 text-mute">
          Discover how MeshWeaver brings peer-to-peer communication and
          asynchronous task distribution together.
        </p>

        <div className="mt-6 flex justify-center gap-3 flex-wrap">
          <a
            href={REPO_URL}
            target="_blank"
            rel="noopener noreferrer"
            className="px-6 py-3 rounded-full bg-gradient-to-r from-acc to-cy text-bg font-semibold"
          >
            Explore GitHub
          </a>

          <a
            href={DOCS_URL}
            target="_blank"
            rel="noopener noreferrer"
            className="px-6 py-3 rounded-full glass"
          >
            Read Documentation
          </a>
        </div>
      </div>
    </Section>
  );
}

export function Footer() {
  return (
    <footer className="border-t border-white/10 py-10 text-sm text-mute">
      <div className="mx-auto max-w-6xl px-5 flex flex-wrap justify-between gap-6">
        <div>
          <p className="font-bold text-white">MeshWeaver</p>
          <p className="max-w-xs">
            Zero-dependency P2P async task broker in Python.
          </p>
        </div>

        <div>
          <a href="#features" className="block">
            Features
          </a>

          <a href="#architecture" className="block">
            Architecture
          </a>

          <a
            href={REPO_URL}
            target="_blank"
            rel="noopener noreferrer"
            className="block"
          >
            GitHub
          </a>
        </div>

        <p>
          Python · asyncio · TCP · JSON · SQLite
          <br />
          © {new Date().getFullYear()} MeshWeaver team
        </p>
      </div>
    </footer>
  );
}
