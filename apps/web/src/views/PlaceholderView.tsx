import { Link } from "@tanstack/react-router";

export interface PlaceholderViewProps {
  title: string;
  description: string;
  nextMilestone: string;
}

export function PlaceholderView({
  title,
  description,
  nextMilestone,
}: PlaceholderViewProps) {
  return (
    <section className="placeholder-card">
      <h1>{title}</h1>
      <p>{description}</p>
      <p className="view-subtitle">{nextMilestone}</p>
      <div className="topbar-actions" style={{ marginTop: "6px" }}>
        <Link to="/dashboard" className="btn btn-sm">
          Go to Dashboard
        </Link>
        <Link to="/board" className="btn btn-sm btn-primary">
          Open Kanban Board
        </Link>
      </div>
    </section>
  );
}
