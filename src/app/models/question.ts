export class Question {
  question: string;
  value: number;
  feedbackText: string;

  constructor(question: string, defaultValue: number = 3) {
    this.question = question;
    this.value = defaultValue;
    this.feedbackText = '';
    this.setFeedback(this.value);
  }

  setFeedback(value: number): void {
    this.value = value;
    if (value <= 1) {
      this.feedbackText = 'Erittäin huono';
    } else if (value === 2) {
      this.feedbackText = 'Huono';
    } else if (value === 3) {
      this.feedbackText = 'Keskinkertainen';
    } else if (value === 4) {
      this.feedbackText = 'Hyvä';
    } else {
      this.feedbackText = 'Erittäin hyvä';
    }
  }
}