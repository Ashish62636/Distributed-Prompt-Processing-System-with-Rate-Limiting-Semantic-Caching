"use client";

import React, { useState, useEffect } from 'react';
import { Send, Activity, Clock, CheckCircle, XCircle, Database, Layers } from 'lucide-react';

interface Job {
  job_id: string;
  idempotency_key: string;
  status: 'pending' | 'processing' | 'completed' | 'failed';
  response?: string;
  latency?: string;
}

export default function Dashboard() {
  const [prompt, setPrompt] = useState('');
  const [jobs, setJobs] = useState<Job[]>([]);
  const [loading, setLoading] = useState(false);

  // Poll for job updates
  useEffect(() => {
    const interval = setInterval(() => {
      setJobs((currentJobs) => {
        const pendingJobs = currentJobs.filter((j) => j.status === 'pending' || j.status === 'processing');
        
        pendingJobs.forEach(async (job) => {
          try {
            const res = await fetch(`/api/jobs/${job.job_id}`);
            if (res.ok) {
              const data = await res.json();
              if (data.status !== job.status) {
                setJobs(prev => prev.map(j => j.job_id === job.job_id ? { ...j, status: data.status, response: data.response } : j));
              }
            }
          } catch (e) {
            console.error("Polling error", e);
          }
        });

        return currentJobs;
      });
    }, 2000);

    return () => clearInterval(interval);
  }, []);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!prompt.trim()) return;

    setLoading(true);
    try {
      const idempotencyKey = crypto.randomUUID();
      const res = await fetch('/api/prompt', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ prompt, idempotency_key: idempotencyKey, tenant_id: 'tenant-acme-prod' })
      });

      if (res.ok) {
        const data = await res.json();
        setJobs(prev => [{ job_id: data.job_id, idempotency_key: idempotencyKey, status: 'pending' }, ...prev]);
        setPrompt('');
      } else {
        alert("Failed to submit job");
      }
    } catch (error) {
      console.error(error);
      alert("Error submitting request");
    } finally {
      setLoading(false);
    }
  };

  const getStatusIcon = (status: string) => {
    switch (status) {
      case 'completed': return <CheckCircle className="w-5 h-5 text-emerald-400" />;
      case 'failed': return <XCircle className="w-5 h-5 text-rose-400" />;
      case 'processing': return <Activity className="w-5 h-5 text-indigo-400 animate-pulse" />;
      default: return <Clock className="w-5 h-5 text-slate-400" />;
    }
  };

  return (
    <div className="min-h-screen bg-[#0B0F19] text-slate-200 selection:bg-indigo-500/30 overflow-hidden relative font-sans">
      
      {/* Background gradients */}
      <div className="absolute top-0 right-0 w-[800px] h-[800px] bg-indigo-600/10 rounded-full blur-[120px] pointer-events-none transform translate-x-1/3 -translate-y-1/3" />
      <div className="absolute bottom-0 left-0 w-[600px] h-[600px] bg-emerald-600/10 rounded-full blur-[120px] pointer-events-none transform -translate-x-1/3 translate-y-1/3" />

      <main className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 py-12 relative z-10">
        
        {/* Header */}
        <header className="mb-12 flex items-center justify-between">
          <div>
            <h1 className="text-4xl md:text-5xl font-extrabold tracking-tight text-white mb-2 flex items-center gap-4">
              <Layers className="w-10 h-10 text-indigo-400" />
              Prompt Gateway
            </h1>
            <p className="text-slate-400 text-lg max-w-2xl">
              High-throughput, horizontally scalable distributed prompt processing across semantic caches and LLM clusters.
            </p>
          </div>
          <div className="hidden sm:flex items-center gap-6 glass-panel px-6 py-3 rounded-2xl border border-white/5 bg-white/5 backdrop-blur-xl">
            <div className="flex items-center gap-3">
              <Database className="w-5 h-5 text-emerald-400" />
              <span className="text-sm font-semibold tracking-wide text-slate-300">Cluster Online</span>
            </div>
            <div className="h-4 w-[1px] bg-white/10" />
            <div className="flex items-center gap-2 text-sm text-slate-400">
              <span className="w-2 h-2 rounded-full bg-emerald-500 animate-pulse" />
              Connected to Redpanda
            </div>
          </div>
        </header>

        {/* Content Grid */}
        <div className="grid grid-cols-1 lg:grid-cols-12 gap-8">
          
          {/* Action Area */}
          <div className="lg:col-span-5 space-y-8">
            <div className="rounded-3xl border border-white/10 bg-white/5 backdrop-blur-2xl p-6 shadow-2xl">
              <h2 className="text-xl font-semibold text-white mb-6 flex items-center gap-2">
                <Send className="w-5 h-5 text-indigo-400" />
                Submit Job Task
              </h2>
              <form onSubmit={handleSubmit}>
                <div className="mb-6 relative">
                  <textarea
                    autoFocus
                    value={prompt}
                    onChange={(e) => setPrompt(e.target.value)}
                    placeholder="Enter a prompt to distribute to the workers..."
                    rows={5}
                    className="w-full bg-white/5 border border-white/10 rounded-2xl p-4 text-white placeholder-slate-500 focus:outline-none focus:ring-2 focus:ring-indigo-500/50 resize-none transition-all duration-300"
                  />
                  {loading && (
                    <div className="absolute inset-0 bg-black/60 rounded-2xl backdrop-blur-sm flex items-center justify-center">
                      <Activity className="w-8 h-8 text-indigo-400 animate-spin" />
                    </div>
                  )}
                </div>
                <button
                  type="submit"
                  disabled={loading || !prompt.trim()}
                  className="w-full relative group overflow-hidden rounded-xl bg-indigo-500 px-6 py-3 text-white font-medium hover:bg-indigo-600 transition-colors duration-300 disabled:opacity-50 disabled:cursor-not-allowed border border-indigo-400/30"
                >
                  <span className="relative z-10 flex items-center justify-center gap-2">
                    Distribute Prompt
                    <Send className="w-4 h-4 translate-x-0 group-hover:translate-x-1 transition-transform" />
                  </span>
                </button>
              </form>
            </div>

            {/* Architecture Metrics Snippet */}
            <div className="rounded-3xl border border-white/10 bg-gradient-to-br from-indigo-500/10 to-teal-500/10 p-6 backdrop-blur-xl">
              <h3 className="text-sm font-semibold uppercase tracking-widest text-slate-400 mb-4">Pipeline Stats</h3>
              <div className="grid grid-cols-2 gap-4">
                <div className="bg-black/20 rounded-xl p-4 border border-white/5">
                  <p className="text-2xl font-bold text-white mb-1">~2ms</p>
                  <p className="text-xs text-slate-500">Cache Hit Lookup</p>
                </div>
                <div className="bg-black/20 rounded-xl p-4 border border-white/5">
                  <p className="text-2xl font-bold text-emerald-400 mb-1">0.95</p>
                  <p className="text-xs text-slate-500">Semantic Threshold</p>
                </div>
              </div>
            </div>
          </div>

          {/* Jobs List */}
          <div className="lg:col-span-7">
            <div className="rounded-3xl border border-white/10 bg-white/[0.02] backdrop-blur-xl h-[600px] flex flex-col shadow-2xl overflow-hidden">
              <div className="border-b border-white/5 p-6 bg-white/[0.01]">
                <h2 className="text-xl font-semibold text-white">Active Jobs stream</h2>
              </div>
              
              <div className="flex-1 overflow-y-auto p-6 space-y-4 custom-scrollbar">
                {jobs.length === 0 ? (
                  <div className="h-full flex flex-col items-center justify-center text-slate-500 text-center">
                    <Clock className="w-12 h-12 mb-4 opacity-50" />
                    <p className="text-lg">No jobs submitted yet.</p>
                    <p className="text-sm opacity-70">Awaiting your prompt...</p>
                  </div>
                ) : (
                  jobs.map((job) => (
                    <div key={job.job_id} className="group flex flex-col gap-4 p-5 rounded-2xl bg-black/40 border border-white/5 hover:bg-white/5 transition-colors duration-300">
                      <div className="flex items-center justify-between">
                        <div className="flex items-center gap-3">
                          {getStatusIcon(job.status)}
                          <div>
                            <p className="text-sm font-medium text-slate-200">Job ID: {job.job_id.substring(0,8)}...</p>
                            <p className="text-xs text-slate-500 font-mono tracking-widest uppercase">{job.status}</p>
                          </div>
                        </div>
                      </div>
                      
                      {job.response && (
                        <div className="mt-2 bg-black/50 rounded-xl p-4 border border-indigo-500/20 text-sm text-slate-300 leading-relaxed font-mono">
                          {job.response}
                        </div>
                      )}
                    </div>
                  ))
                )}
              </div>
            </div>
          </div>

        </div>
      </main>
    </div>
  );
}
