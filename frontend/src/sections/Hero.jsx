
import { motion } from 'framer-motion';
import { Github, ArrowRight } from 'lucide-react';
import NetworkGraph from '../components/NetworkGraph';

const GITHUB_URL =
  'https://github.com/Shivam0810-mis/MeshWeaver-Zero-Dependency-P2P-Async-Task-Broker';

export default function Hero() {
  return (
    <section
      id="home"
      className="mx-auto max-w-6xl px-5 pt-16 pb-20 grid lg:grid-cols-2 gap-10 items-center"
    >
      <motion.div
        initial={{ opacity: 0, y: 20 }}
        animate={{ opacity: 1, y: 0 }}
        transition={{ duration: 0.7 }}
      >
        <h1 className="text-4xl md:text-6xl font-extrabold leading-tight">
          Distributed Tasks.{' '}
          <span className="grad">Without Central Dependency.</span>
        </h1>

        <p className="mt-5 text-mute text-lg">
          A lightweight peer-to-peer asynchronous task broker designed to
          distribute workloads across connected nodes without external broker
          infrastructure.
        </p>

        <div className="mt-8 flex flex-wrap gap-3">
          {/* Explore the website */}
          <a
            href="#about"
            className="px-6 py-3 rounded-full bg-gradient-to-r from-acc to-cy font-semibold text-bg flex gap-2 items-center"
          >
            Explore MeshWeaver
            <ArrowRight size={18} />
          </a>

          {/* Team GitHub repository */}
          <a
            href={GITHUB_URL}
            target="_blank"
            rel="noopener noreferrer"
            className="px-6 py-3 rounded-full glass flex gap-2 items-center"
          >
            <Github size={18} />
            View on GitHub
          </a>
        </div>

        <ul className="mt-8 flex flex-wrap gap-2 text-xs text-mute">
          {[
            'Peer-to-Peer Network',
            'Asynchronous Processing',
            'Zero External Broker',
          ].map((t) => (
            <li
              key={t}
              className="px-3 py-1 rounded-full border border-white/10 bg-white/5"
            >
              {t}
            </li>
          ))}
        </ul>
      </motion.div>

      <NetworkGraph />
    </section>
  );
}
